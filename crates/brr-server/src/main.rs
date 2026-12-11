//! BRR server binary.
//!
//! Thin shell over [`brr_server::startup`]. All logic lives in the library
//! crate so it can be tested without running the binary.

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Configure jemalloc heap profiling when the `profiling` feature is enabled.
///
/// - `prof:true` — enable profiling infrastructure
/// - `prof_active:true` — start sampling immediately
/// - `lg_prof_sample:19` — sample every 2^19 = 512 KiB of allocation on average
#[cfg(feature = "profiling")]
#[allow(non_upper_case_globals, unsafe_code)]
#[export_name = "malloc_conf"]
pub static malloc_conf: &[u8] = b"prof:true,prof_active:true,lg_prof_sample:19\0";

use std::fmt;
use std::io::IsTerminal;
use std::path::PathBuf;

use anyhow::{Context, Result};
use brr_server::config::Config;
use brr_server::threading::{
    install_data_plane_thread_launcher, ControlPlaneRuntimeConfig, ThreadingLayout,
};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime, SystemTime};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::EnvFilter;

/// Collapse `brr_*` targets to just the crate name (e.g.
/// `brr_storage::keyspace_store::slot_validation` → `brr_storage`). Third-party
/// targets like `hyper::client::conn` are left untouched so their module path
/// stays useful for debugging.
struct BrrTargetFormat {
    timer: SystemTime,
}

impl<S, N> FormatEvent<S, N> for BrrTargetFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        self.timer.format_time(&mut writer)?;
        let target = meta.target();
        let display_target = if target.starts_with("brr") {
            target.split_once("::").map_or(target, |(c, _)| c)
        } else {
            target
        };
        write!(writer, " {:>5} {}: ", meta.level(), display_target)?;
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        writeln!(writer)
    }
}

fn main() -> Result<()> {
    // Color when stdout is a TTY, plain text otherwise — keeps `cargo run`
    // readable while preventing ANSI escape sequences from ending up in
    // container log streams (e.g. Datadog) as garbled `[2m...[0m` noise.
    let filter = EnvFilter::from_default_env().add_directive("brr=info".parse()?);
    tracing_subscriber::fmt()
        .with_ansi(std::io::stdout().is_terminal())
        .with_env_filter(filter)
        .event_format(BrrTargetFormat { timer: SystemTime })
        .init();
    install_panic_hook();

    let args: Vec<String> = std::env::args().collect();

    // Pre-load the TOML config (when running in normal mode) so its
    // `[threading]` section can drive the runtime build. The runtime must
    // be built before the rest of startup runs, so by this point we are
    // committed to whatever pinning decision the file requested.
    let preloaded_config = match args.get(1) {
        Some(a) if a == "serve-in-place" => None,
        Some(path) => Some(Config::load(&PathBuf::from(path))?),
        None => None,
    };
    let pin_from_config = preloaded_config
        .as_ref()
        .is_some_and(|c| c.threading.pin_cpus);

    let threading = ThreadingLayout::from_config_and_env(pin_from_config);
    install_data_plane_thread_launcher().context("failed to start data-plane thread launcher")?;
    let control_runtime_config = ControlPlaneRuntimeConfig::from_env(&threading);
    let control_runtime = control_runtime_config
        .build_runtime()
        .context("failed to build control-plane Tokio runtime")?;
    control_runtime_config.apply_to_current_thread();
    let control_handle = control_runtime.handle().clone();
    let app_handle = control_handle.clone();

    let app_task = control_handle
        .spawn(async move { async_main(args, preloaded_config, threading, app_handle).await });
    control_runtime.block_on(async move {
        app_task
            .await
            .map_err(|e| anyhow::anyhow!("control-plane main task failed: {e}"))?
    })
}

async fn async_main(
    args: Vec<String>,
    preloaded_config: Option<Config>,
    threading: ThreadingLayout,
    control_handle: tokio::runtime::Handle,
) -> Result<()> {
    if args.get(1).is_some_and(|a| a == "serve-in-place") {
        let setup =
            brr_server::startup::setup_in_place_on_runtime(&args[2..], threading, &control_handle)
                .await?;
        return brr_server::startup::serve(setup).await;
    }

    let config = preloaded_config
        .context("Usage: brr <config-file>\n       brr serve-in-place <manifest> [--bind ADDR]")?;

    let setup =
        brr_server::startup::setup_normal_with_config(config, threading, &control_handle).await?;
    brr_server::startup::serve(setup).await
}

fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        eprintln!(
            "fatal panic: aborting brr process; forced backtrace:\n{}",
            std::backtrace::Backtrace::force_capture()
        );
    }));
}
