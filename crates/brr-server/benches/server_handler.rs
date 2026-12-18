use std::collections::HashMap;
use std::hint::black_box;
use std::mem::ManuallyDrop;
use std::sync::Arc;
use std::time::Duration;

use brr_metrics::{CmdKind, CmdTimer};
use brr_protocol::{compute_slot, parse_command, Command, RespValue};
use brr_server::resp_protocol_server::{
    execute_single, AccessError, KeyspaceAccess, KeyspaceScanState, KeyspaceScanner,
    SchedulingConfig, ServerState,
};
use brr_server::server_phase::{PhaseCell, ServerPhase};
use brr_server::topology::{Topology, TopologyManager};
use brr_storage::manifest::VersionedFileSet;
use brr_storage::test_support::{no_poll_coordinator, no_poll_coordinator_uring};
use brr_storage::{
    KeyspaceEngineHandle, KeyspaceIdentifier, KeyspaceScanCursor, PositionedKeyspaceScanResult,
};
use bytes::Bytes;
use iai_callgrind::{library_benchmark, library_benchmark_group, main};
use sha2::Digest;
use tempfile::TempDir;

struct BenchKeyspaceAccess {
    scan_states: HashMap<String, KeyspaceScanState>,
    handles: HashMap<String, Option<KeyspaceEngineHandle>>,
    scan_entries: Vec<(KeyspaceIdentifier, String, KeyspaceScanState)>,
    /// When non-zero, each async `get` first sleeps `n * step` (n = arrival
    /// order), forcing every completion onto its own reactor tick. Models
    /// worst-case staggered I/O completions: strategies that sweep-poll all
    /// unfinished futures per wake (`join_all`) pay their maximum re-poll
    /// bill, while targeted-wake executors poll once per completion.
    stagger_step_micros: std::cell::Cell<u64>,
    stagger_counter: std::cell::Cell<u64>,
}

impl BenchKeyspaceAccess {
    fn handle(&self, keyspace: &str) -> Option<&KeyspaceEngineHandle> {
        self.handles.get(keyspace)?.as_ref()
    }
}

struct BenchKeyspaceScanner<'a> {
    scan_state: KeyspaceScanState,
    handle: Option<&'a KeyspaceEngineHandle>,
}

impl KeyspaceScanner for BenchKeyspaceScanner<'_> {
    fn scan_state(&self) -> KeyspaceScanState {
        self.scan_state
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> Result<PositionedKeyspaceScanResult, AccessError> {
        let Some(handle) = self.handle else {
            return Ok(PositionedKeyspaceScanResult {
                keys: Vec::new(),
                next: None,
            });
        };
        handle
            .scan_positioned(cursor, limit)
            .await
            .map_err(|e| AccessError(e.to_string()))
    }
}

impl KeyspaceAccess for BenchKeyspaceAccess {
    type Scanner<'a> = BenchKeyspaceScanner<'a>;

    async fn get(
        &self,
        keyspace: &str,
        slot: u16,
        key: &[u8],
    ) -> Result<Option<Bytes>, AccessError> {
        let step = self.stagger_step_micros.get();
        if step > 0 {
            let n = self.stagger_counter.get() + 1;
            self.stagger_counter.set(n);
            compio::time::sleep(Duration::from_micros(step * n)).await;
        }
        let Some(handle) = self.handle(keyspace) else {
            return Ok(None);
        };
        handle
            .get(slot, key)
            .await
            .map_err(|e| AccessError(e.to_string()))
    }

    async fn multi_get(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<Vec<Option<Bytes>>, AccessError> {
        let Some(handle) = self.handle(keyspace) else {
            return Ok(vec![None; keys.len()]);
        };
        let mut values = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(max_batch_size.max(1)) {
            values.extend(
                handle
                    .multi_get(slot, chunk)
                    .await
                    .map_err(|e| AccessError(e.to_string()))?,
            );
        }
        Ok(values)
    }

    async fn exists(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<i64, AccessError> {
        let Some(handle) = self.handle(keyspace) else {
            return Ok(0);
        };
        let mut count = 0i64;
        for chunk in keys.chunks(max_batch_size.max(1)) {
            for key in chunk {
                if handle
                    .exists(slot, key)
                    .await
                    .map_err(|e| AccessError(e.to_string()))?
                {
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    fn scan(&self, keyspace: &str) -> Option<Self::Scanner<'_>> {
        Some(BenchKeyspaceScanner {
            scan_state: self.scan_states.get(keyspace).copied()?,
            handle: self.handle(keyspace),
        })
    }

    fn scan_entries_by_id(&self) -> Vec<(KeyspaceIdentifier, String, KeyspaceScanState)> {
        self.scan_entries.clone()
    }
}

struct BenchEnv {
    state: ServerState,
    stores: BenchKeyspaceAccess,
    topology: Arc<Topology>,
    runtime: compio::runtime::Runtime,
    /// Hosts the block-cache background core for cache-enabled envs; cache
    /// inserts are silently dropped once this runtime is gone.
    _bg_runtime: Option<tokio::runtime::Runtime>,
    _tmpdir: TempDir,
}

fn make_test_fileset(
    tmp: &TempDir,
    keyspace: &str,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> VersionedFileSet {
    let sst_path = tmp.path().join(format!("{keyspace}.sst"));
    let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();
    let content = std::fs::read(&sst).unwrap();
    let checksum = brr_storage::Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let abs = std::fs::canonicalize(&sst).unwrap();
    let url = format!("file://{}", abs.display());
    let fi = brr_storage::FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    VersionedFileSet::single_group("v1".to_string(), vec![fi])
}

fn create_bench_env() -> BenchEnv {
    create_bench_env_with(false)
}

/// Build a bench env with the mmap page-cache read fast path enabled (the prod
/// default, `enable_mmap = true`).
fn create_bench_env_mmap() -> BenchEnv {
    create_bench_env_with(true)
}

/// Like `create_bench_env` but with the experimental block cache enabled and
/// its background insert core running, so warm GETs become cache hits without
/// depending on page-cache residency probing (unavailable in some sandboxes
/// and unreliable under valgrind). Mmap stays off: a resident-mmap read skips
/// the cache insert, so warm-up would never produce cache hits.
fn create_bench_env_cache() -> BenchEnv {
    let tmpdir = TempDir::new().unwrap();
    let coordinator = Arc::new(brr_storage::Coordinator::new(brr_storage::StorageConfig {
        experimental_block_cache: true,
        block_cache_size: Some(64 * 1024 * 1024),
        enable_mmap: false,
        ..brr_storage::test_support::no_poll_storage_config(tmpdir.path())
    }));
    // Cache inserts drain on a background core; without one they queue
    // forever and warm reads never become cache hits.
    let bg_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    coordinator.spawn_cache_background(bg_runtime.handle());
    let mut env = finish_bench_env(tmpdir, &coordinator);
    env._bg_runtime = Some(bg_runtime);
    env
}

fn create_bench_env_with(enable_mmap: bool) -> BenchEnv {
    let tmpdir = TempDir::new().unwrap();

    let coordinator = Arc::new(if enable_mmap {
        no_poll_coordinator(tmpdir.path())
    } else {
        no_poll_coordinator_uring(tmpdir.path())
    });
    finish_bench_env(tmpdir, &coordinator)
}

fn finish_bench_env(tmpdir: TempDir, coordinator: &Arc<brr_storage::Coordinator>) -> BenchEnv {
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
        .map(|i| {
            (
                format!("key{i:04}").into_bytes(),
                format!("value{i:04}").into_bytes(),
            )
        })
        .collect();
    let fileset = make_test_fileset(&tmpdir, "bench", entries);
    let store = coordinator.create_ready_store("bench".to_string());

    let setup_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    setup_runtime
        .block_on(store.update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup))
        .unwrap();
    drop(setup_runtime);

    let addr = "127.0.0.1:6379".parse().unwrap();
    let topology_manager = TopologyManager::new(None, addr).unwrap();
    let topology = topology_manager.current().clone();

    let state = ServerState {
        coordinator: Arc::clone(coordinator),
        topology_manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: std::time::Instant::now(),
        server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
    };

    let runtime = compio::runtime::Runtime::new().unwrap();

    let stores = runtime.block_on(async {
        let snapshots = coordinator.published_engine_snapshots();
        let mut scan_states = HashMap::with_capacity(snapshots.len());
        let mut handles = HashMap::with_capacity(snapshots.len());
        let mut scan_entries = Vec::with_capacity(snapshots.len());
        for (keyspace, published) in snapshots {
            let scan_state = KeyspaceScanState::from_published_snapshot(&published);
            scan_states.insert(keyspace.clone(), scan_state);
            scan_entries.push((published.keyspace_identifier, keyspace.clone(), scan_state));
            let handle = Some(published.engine_snapshot.open_handle().await.unwrap());
            handles.insert(keyspace, handle);
        }
        scan_entries.sort_by_key(
            |(id, _, _): &(KeyspaceIdentifier, String, KeyspaceScanState)| id.as_u16(),
        );
        BenchKeyspaceAccess {
            scan_states,
            handles,
            scan_entries,
            stagger_step_micros: std::cell::Cell::new(0),
            stagger_counter: std::cell::Cell::new(0),
        }
    });

    // Warm the page cache so the benchmarks measure the steady-state mmap-hit
    // read path, not a cold first touch. A cold data-block read takes the async
    // io_uring branch of `UringBlockReader::read_dispatch` (plus a `quanta`
    // timer); its completion-poll count is wall-clock-dependent, so under
    // callgrind the instruction count is non-deterministic — `server_get_hit`
    // swung ~±14% on byte-identical code. Reading every key once populates the
    // page cache, so the measured GET takes the deterministic mmap memcpy path
    // (and measures the steady-state hot path rather than cold I/O). Setup is
    // not measured by iai-callgrind, so this warmup is free.
    runtime.block_on(async {
        for i in 0..100u32 {
            let storage_key = format!("key{i:04}");
            let slot = compute_slot(format!("bench:{storage_key}").as_bytes());
            let _ = stores.get("bench", slot, storage_key.as_bytes()).await;
        }
    });

    BenchEnv {
        state,
        stores,
        topology,
        runtime,
        _bg_runtime: None,
        _tmpdir: tmpdir,
    }
}

fn parse_cmd(data: &[u8]) -> Command<'_> {
    let (result, _) = parse_command(data).expect("valid RESP frame");
    result.expect("valid command")
}

fn setup_get_hit() -> (BenchEnv, Vec<u8>) {
    let env = create_bench_env();
    let data = b"*2\r\n$3\r\nGET\r\n$13\r\nbench:key0042\r\n".to_vec();
    (env, data)
}

fn setup_get_miss() -> (BenchEnv, Vec<u8>) {
    let env = create_bench_env();
    let data = b"*2\r\n$3\r\nGET\r\n$17\r\nbench:nonexistent\r\n".to_vec();
    (env, data)
}

fn setup_mget_mixed() -> (BenchEnv, Vec<u8>) {
    let env = create_bench_env();
    let data = b"*4\r\n$4\r\nMGET\r\n$13\r\nbench:key0001\r\n$13\r\nbench:key0050\r\n$14\r\nbench:missing1\r\n".to_vec();
    (env, data)
}

fn setup_exists() -> (BenchEnv, Vec<u8>) {
    let env = create_bench_env();
    let data = b"*3\r\n$6\r\nEXISTS\r\n$13\r\nbench:key0010\r\n$13\r\nbench:key0099\r\n".to_vec();
    (env, data)
}

fn setup_ping() -> (BenchEnv, Vec<u8>) {
    let env = create_bench_env();
    let data = b"*1\r\n$4\r\nPING\r\n".to_vec();
    (env, data)
}

fn run_single(env: &mut BenchEnv, cmd: &Command<'_>) -> RespValue {
    let runtime = &mut env.runtime;
    let state = &env.state;
    let topology = &env.topology;
    let stores = &env.stores;
    runtime.block_on(execute_single(
        black_box(state),
        black_box(topology),
        black_box(cmd),
        black_box(stores),
    ))
}

#[library_benchmark]
#[bench::get_hit(setup = setup_get_hit)]
fn server_get_hit((env, data): (BenchEnv, Vec<u8>)) -> RespValue {
    let mut env = ManuallyDrop::new(env);
    let cmd = parse_cmd(&data);
    run_single(&mut env, &cmd)
}

/// GET that finds its key on the **mmap page-cache fast path** — the production
/// warm path (`enable_mmap = true`, pages resident). The setup runs one warm GET
/// so the measured read takes the resident mmap branch and the decode/codec
/// state is already hot; this measures steady-state warm-path GET cost, not the
/// first-touch read that `server_get_hit` (mmap off → io_uring) captures.
fn setup_get_hit_mmap() -> (BenchEnv, Vec<u8>) {
    let mut env = create_bench_env_mmap();
    let data = b"*2\r\n$3\r\nGET\r\n$13\r\nbench:key0042\r\n".to_vec();
    let cmd = parse_cmd(&data);
    // Verify the resident path actually finds the value: a broken borrowed
    // decode would silently return NotFound, which would look *faster* and make
    // this benchmark a lie. Runs in setup (unmeasured).
    let warm = run_single(&mut env, &cmd);
    assert!(
        matches!(&warm, RespValue::BulkString(Some(v)) if v.as_ref() == b"value0042"),
        "mmap-hit warm GET must find its value via the resident path; got {warm:?}"
    );
    black_box(warm);
    (env, data)
}

#[library_benchmark]
#[bench::get_hit_mmap(setup = setup_get_hit_mmap)]
fn server_get_hit_mmap((env, data): (BenchEnv, Vec<u8>)) -> RespValue {
    let mut env = ManuallyDrop::new(env);
    let cmd = parse_cmd(&data);
    run_single(&mut env, &cmd)
}

#[library_benchmark]
#[bench::get_miss(setup = setup_get_miss)]
fn server_get_miss((env, data): (BenchEnv, Vec<u8>)) -> RespValue {
    let mut env = ManuallyDrop::new(env);
    let cmd = parse_cmd(&data);
    run_single(&mut env, &cmd)
}

#[library_benchmark]
#[bench::mget_mixed(setup = setup_mget_mixed)]
fn server_mget_mixed((env, data): (BenchEnv, Vec<u8>)) -> RespValue {
    let mut env = ManuallyDrop::new(env);
    let cmd = parse_cmd(&data);
    run_single(&mut env, &cmd)
}

#[library_benchmark]
#[bench::exists(setup = setup_exists)]
fn server_exists((env, data): (BenchEnv, Vec<u8>)) -> RespValue {
    let mut env = ManuallyDrop::new(env);
    let cmd = parse_cmd(&data);
    run_single(&mut env, &cmd)
}

#[library_benchmark]
#[bench::ping(setup = setup_ping)]
fn server_ping((env, data): (BenchEnv, Vec<u8>)) -> RespValue {
    let mut env = ManuallyDrop::new(env);
    let cmd = parse_cmd(&data);
    run_single(&mut env, &cmd)
}

struct FullPathEnv {
    state: ServerState,
    stores: BenchKeyspaceAccess,
    topology: Arc<Topology>,
    commands_raw: Vec<u8>,
    runtime: compio::runtime::Runtime,
    _tmpdir: TempDir,
}

fn create_full_path_env(commands: &[u8]) -> FullPathEnv {
    let env = create_bench_env();
    FullPathEnv {
        state: env.state,
        stores: env.stores,
        topology: env.topology,
        commands_raw: commands.to_vec(),
        runtime: env.runtime,
        _tmpdir: env._tmpdir,
    }
}

fn setup_full_path_get() -> FullPathEnv {
    create_full_path_env(b"*2\r\n$3\r\nGET\r\n$13\r\nbench:key0042\r\n")
}

fn setup_full_path_pipeline() -> FullPathEnv {
    let mut commands = Vec::new();
    for i in [0, 10, 20, 30, 40, 50, 60, 70, 80, 90] {
        commands
            .extend_from_slice(format!("*2\r\n$3\r\nGET\r\n$13\r\nbench:key{i:04}\r\n").as_bytes());
    }
    create_full_path_env(&commands)
}

fn setup_full_path_mixed_workload() -> FullPathEnv {
    let commands = b"*1\r\n$4\r\nPING\r\n\
                     *2\r\n$3\r\nGET\r\n$13\r\nbench:key0042\r\n\
                     *4\r\n$4\r\nMGET\r\n$13\r\nbench:key0001\r\n$13\r\nbench:key0050\r\n$13\r\nbench:key0099\r\n\
                     *3\r\n$6\r\nEXISTS\r\n$13\r\nbench:key0010\r\n$13\r\nbench:key0099\r\n\
                     *2\r\n$3\r\nGET\r\n$17\r\nbench:nonexistent\r\n";
    create_full_path_env(commands)
}

fn run_full_path(env: &mut FullPathEnv) {
    let mut offset = 0;
    let buf_len = env.commands_raw.len();
    while offset < buf_len {
        let parsed = parse_command(&env.commands_raw[offset..]);
        match parsed {
            Some((Ok(cmd), consumed)) => {
                offset += consumed;
                let runtime = &mut env.runtime;
                let state = &env.state;
                let topology = &env.topology;
                let stores = &env.stores;
                let _ = runtime.block_on(execute_single(state, topology, &cmd, stores));
            }
            Some((Err(_), consumed)) => {
                offset += consumed;
            }
            None => break,
        }
    }
}

#[library_benchmark]
#[bench::get(setup = setup_full_path_get)]
fn full_path_get(env: FullPathEnv) {
    let mut env = ManuallyDrop::new(env);
    run_full_path(black_box(&mut env));
}

#[library_benchmark]
#[bench::pipeline_10(setup = setup_full_path_pipeline)]
fn full_path_pipeline(env: FullPathEnv) {
    let mut env = ManuallyDrop::new(env);
    run_full_path(black_box(&mut env));
}

#[library_benchmark]
#[bench::mixed(setup = setup_full_path_mixed_workload)]
fn full_path_mixed(env: FullPathEnv) {
    let mut env = ManuallyDrop::new(env);
    run_full_path(black_box(&mut env));
}

library_benchmark_group!(
    name = server_handler;
    benchmarks =
        server_get_hit,
        server_get_hit_mmap,
        server_get_miss,
        server_mget_mixed,
        server_exists,
        server_ping
);

library_benchmark_group!(
    name = full_serving_path;
    benchmarks =
        full_path_get,
        full_path_pipeline,
        full_path_mixed
);

// ---------------------------------------------------------------------------
// Batch execution strategies (the connection-loop chunk body)
// ---------------------------------------------------------------------------
//
// The benches above call `execute_single` straight through `block_on`, so
// they never touch the connection loop's batch machinery. These benches run
// the same 10-GET pipeline through both chunk-body strategies in one binary:
//
//   - `batch_via_spawn`: the pre-`join_all` strategy — every command becomes
//     a future drained through `FuturesOrdered`, paying a task node and waker
//     bookkeeping per command even when each one is ready on its first poll.
//   - `batch_join_all`: the connection loop's strategy — `join_all` polls
//     every command future in submission order on its first poll, so no-I/O
//     commands complete inline with one boxed slice per chunk as the only
//     allocation, and suspended commands resume in place.
//
// Three scenarios bound the strategies from both sides: `pipeline_10_warm`
// (every GET is a block-cache hit — the inline best case),
// `pipeline_10_declined` (mmap off, no cache: every GET needs a uring read,
// completions land together), and `pipeline_10_staggered` (every completion
// on its own reactor tick — the worst case for `join_all`'s sweep re-polls).

fn parse_batch(data: &[u8]) -> Vec<Command<'_>> {
    let mut cmds = Vec::new();
    let mut offset = 0;
    while offset < data.len() {
        let (result, consumed) = parse_command(&data[offset..]).expect("complete RESP frame");
        cmds.push(result.expect("valid command"));
        offset += consumed;
    }
    cmds
}

fn pipeline_data(keys: &[u32]) -> Vec<u8> {
    let mut data = Vec::new();
    for i in keys {
        data.extend_from_slice(format!("*2\r\n$3\r\nGET\r\n$13\r\nbench:key{i:04}\r\n").as_bytes());
    }
    data
}

fn pipeline_10_data() -> Vec<u8> {
    pipeline_data(&[0, 10, 20, 30, 40, 50, 60, 70, 80, 90])
}

/// Depth-1 warm scenario: the non-pipelined client shape, one command per
/// batch. The connection loop awaits it directly with no join machinery;
/// the delta against `batch_via_spawn` is the full per-command machinery
/// cost for the most common production batch size.
fn setup_warm_single() -> (BenchEnv, Vec<u8>) {
    setup_warm_with(&[0])
}

fn setup_warm_pipeline() -> (BenchEnv, Vec<u8>) {
    setup_warm_with(&[0, 10, 20, 30, 40, 50, 60, 70, 80, 90])
}

fn setup_warm_with(keys: &[u32]) -> (BenchEnv, Vec<u8>) {
    let mut env = create_bench_env_cache();
    let data = pipeline_data(keys);
    let cmds = parse_batch(&data);
    let cache = env
        .state
        .coordinator
        .sst_cache()
        .expect("cache env must have a block cache")
        .clone();
    // Cache inserts drain asynchronously on the background core. Re-read the
    // batch (re-sending any insert the bounded channel dropped) until a full
    // round is served entirely from the cache, so the measured iteration is
    // deterministic cache hits — a cold uring read's completion-poll count is
    // wall-clock-dependent and swings instruction counts under callgrind.
    let mut rounds = 0;
    loop {
        let (hits_before, _) = cache.stats();
        for cmd in &cmds {
            let warm = run_single(&mut env, cmd);
            assert!(
                matches!(&warm, RespValue::BulkString(Some(_))),
                "warm GET must find its value; got {warm:?}"
            );
        }
        let (hits_after, _) = cache.stats();
        if hits_after - hits_before >= cmds.len() as u64 {
            break;
        }
        rounds += 1;
        assert!(rounds < 1000, "warm keys never became cache hits");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_strategies_agree(&mut env, &cmds);
    (env, data)
}

/// The decline scenario: every key is present but every read needs real I/O
/// (mmap off, no block cache), with all uring completions landing together.
fn setup_declined_pipeline() -> (BenchEnv, Vec<u8>) {
    let mut env = create_bench_env();
    assert!(
        env.state.coordinator.sst_cache().is_none(),
        "declined scenario must run without a block cache"
    );
    let data = pipeline_10_data();
    let cmds = parse_batch(&data);
    for cmd in &cmds {
        let warm = run_single(&mut env, cmd);
        assert!(
            matches!(&warm, RespValue::BulkString(Some(_))),
            "GET must find its value; got {warm:?}"
        );
    }
    assert_strategies_agree(&mut env, &cmds);
    (env, data)
}

/// The staggered-completion decline scenario: like `setup_declined_pipeline`,
/// but every GET completes on its own reactor tick (per-key timer delays).
/// `join_all` re-polls every unfinished future on each of the 10 wakes
/// (~k²/2 re-polls); the gap to `pipeline_10_declined` bounds that re-poll
/// amplification.
fn setup_staggered_pipeline() -> (BenchEnv, Vec<u8>) {
    let (env, data) = setup_declined_pipeline();
    // 5 ms spacing keeps each completion on a distinct tick even under
    // callgrind's ~50x instruction-execution slowdown.
    env.stores.stagger_step_micros.set(5_000);
    (env, data)
}

/// Warm up both batch strategies (the first `CmdTimer` pays quanta TSC
/// calibration, the first batch pays futures first-touch costs — one-time
/// costs that would dwarf the per-batch delta under callgrind) and require
/// identical responses, so a wrong-answer strategy cannot look fast.
fn assert_strategies_agree(env: &mut BenchEnv, cmds: &[Command<'_>]) {
    let spawn = run_batch_via_spawn(env, cmds);
    let join = run_batch_join_all(env, cmds);
    assert_eq!(spawn, join, "batch_join_all diverged from batch_via_spawn");
    black_box((spawn, join));
}

/// The pre-`join_all` connection-loop strategy: one future per command,
/// drained through `FuturesOrdered` inside the connection task.
fn run_batch_via_spawn(env: &mut BenchEnv, cmds: &[Command<'_>]) -> Vec<RespValue> {
    use futures::stream::{FuturesOrdered, StreamExt};

    let state = &env.state;
    let topology = &env.topology;
    let stores = &env.stores;
    env.runtime.block_on(async move {
        let futs: FuturesOrdered<_> = cmds
            .iter()
            .map(|cmd| async move {
                let _timer = CmdTimer::new(CmdKind::Get);
                execute_single(state, topology, cmd, stores).await
            })
            .collect();
        futs.collect::<Vec<_>>().await
    })
}

/// The connection loop's strategy: a depth-1 chunk is awaited directly (no
/// slice allocation), deeper chunks go through `join_all`, which completes
/// no-I/O commands on the first poll and resumes suspended ones in place.
/// Mirrors the chunk body in `net/connection.rs`.
fn run_batch_join_all(env: &mut BenchEnv, cmds: &[Command<'_>]) -> Vec<RespValue> {
    let state = &env.state;
    let topology = &env.topology;
    let stores = &env.stores;
    env.runtime.block_on(async move {
        if let [cmd] = cmds {
            let _timer = CmdTimer::new(CmdKind::Get);
            return vec![execute_single(state, topology, cmd, stores).await];
        }
        futures::future::join_all(cmds.iter().map(|cmd| async move {
            let _timer = CmdTimer::new(CmdKind::Get);
            execute_single(state, topology, cmd, stores).await
        }))
        .await
    })
}

#[library_benchmark]
#[bench::single_warm(setup = setup_warm_single)]
#[bench::pipeline_10_warm(setup = setup_warm_pipeline)]
#[bench::pipeline_10_declined(setup = setup_declined_pipeline)]
#[bench::pipeline_10_staggered(setup = setup_staggered_pipeline)]
fn batch_via_spawn((env, data): (BenchEnv, Vec<u8>)) -> Vec<RespValue> {
    let mut env = ManuallyDrop::new(env);
    let cmds = parse_batch(&data);
    run_batch_via_spawn(black_box(&mut env), &cmds)
}

#[library_benchmark]
#[bench::single_warm(setup = setup_warm_single)]
#[bench::pipeline_10_warm(setup = setup_warm_pipeline)]
#[bench::pipeline_10_declined(setup = setup_declined_pipeline)]
#[bench::pipeline_10_staggered(setup = setup_staggered_pipeline)]
fn batch_join_all((env, data): (BenchEnv, Vec<u8>)) -> Vec<RespValue> {
    let mut env = ManuallyDrop::new(env);
    let cmds = parse_batch(&data);
    run_batch_join_all(black_box(&mut env), &cmds)
}

library_benchmark_group!(
    name = batch_execution;
    benchmarks =
        batch_via_spawn,
        batch_join_all
);

main!(
    library_benchmark_groups = server_handler,
    full_serving_path,
    batch_execution
);
