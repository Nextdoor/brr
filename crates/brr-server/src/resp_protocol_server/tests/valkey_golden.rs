//! brr's replies compared with replies recorded from real Valkey.
//!
//! Every other protocol test in this crate asserts what we believe Valkey
//! sends, read from its source or docs. When that belief is wrong, the code
//! and its test are wrong together and the test passes (issue #33). These
//! tests take the belief out of the loop: `testdata/valkey/<version>/` holds
//! the raw reply bytes real Valkey sent to [`SCRIPTS`], and
//! [`replies_match_recorded_valkey`] sends brr the same scripts and compares.
//!
//! Both sides are read with a strict RESP3 reader (`frame`), so a malformed
//! reply fails rather than comparing equal to a well-formed one. The
//! comparison is then structural: the frame type at every level (`%` vs `*`,
//! `=` vs `$`, `_` vs `$-1`), every map key (its type too) in order, array
//! lengths, every scalar's bytes, error text, and the line layout of
//! INFO-style text must match. It is loosened only where two correct servers
//! must differ, and each loosening is as narrow as it can be:
//!
//! - A server's own node ID, IP, port, version and client ID are masked to
//!   placeholders, only at the reply paths that report them, and only when
//!   the value there is that server's own (the client ID: a positive
//!   integer). See [`ServerFacts::masks`]. This also hides that brr's node
//!   IDs are `host:port`, not Valkey's 40 hex digits: that is deliberate
//!   (`node_id_from_address` in `topology.rs`), since clients treat node
//!   IDs as opaque. A reply that already contains a placeholder fails the
//!   test (`DiffKind::Placeholder`), since it would compare equal to a
//!   masked value.
//! - CLUSTER NODES is compared line by line and column by column, with the
//!   node ID and address masked as above ([`ServerFacts::mask_nodes_line`]).
//! - SCAN pages are compared as sorted lists: the cursor must match, and the
//!   keys in a page may come in any order, since that is each server's hash
//!   order, but each key must appear as often on both sides.
//! - INFO compares sections, field names and their order, and shared
//!   values: exactly, except the few that differ between any two processes
//!   (uptime, process ID; `PER_PROCESS_INFO_FIELDS`), which need only stay
//!   numeric. CLUSTER INFO compares every value exactly.
//!
//! Integration tests and unit tests cover what these cannot: brr's own INFO
//! values and its replies with more than one node.
//!
//! Differences that brr accepts, on purpose or as recorded in an issue, are
//! listed in [`DIVERGENCES`] with the reason. Anything not listed fails the
//! test, and so does a listed difference that no longer occurs, so the list
//! cannot go stale. Because an entry is a pattern, every occurrence it
//! excuses is also pinned in `testdata/valkey/excused.txt`: a difference that
//! disappears on one version or protocol, or a new one hidden by a broad
//! entry, fails the test until that file is rewritten with
//! `BRR_VALKEY_GOLDEN_BLESS=1`.
//!
//! Not covered here: replies that need more than one node or a failed shard
//! (`MOVED`, `CLUSTERDOWN`, replica entries in CLUSTER SHARDS/NODES/SLOTS);
//! the integration suite covers those against brr alone. `COMMAND` and
//! `COMMAND DOCS` without arguments are left out because brr answers them
//! with empty replies on purpose and Valkey's are hundreds of kilobytes.
//!
//! To re-record, run `scripts/record-valkey-golden.sh`; see
//! `docs/development/testing.md`.

mod frame;

use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};

use frame::{Diff, DiffKind, Frame};

use super::*;

/// A sequence of commands sent on one connection, as whitespace-separated
/// words (no argument in the corpus contains a space).
struct Script {
    name: &'static str,
    /// Also run the script after `HELLO 3`. Off for scripts that switch
    /// protocol themselves.
    resp3: bool,
    /// How the server is set up to advertise itself while the script runs.
    advertise: Advertise,
    commands: &'static [&'static str],
}

/// What a server advertises as its own endpoint: Valkey's
/// `cluster-preferred-endpoint-type` and `cluster-announce-hostname`, brr's
/// `preferred_endpoint_type` and a discovered pod's DNS name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Advertise {
    /// Its IP, with no hostname known.
    Ip,
    /// Its IP, with [`GOLDEN_HOSTNAME`] as metadata: brr on Kubernetes by
    /// default.
    IpWithHostname,
    /// [`GOLDEN_HOSTNAME`], with the IP as metadata: brr on Kubernetes with
    /// `preferred_endpoint_type = "hostname"`.
    Hostname,
}

/// The hostname both servers announce in scripts that set one.
const GOLDEN_HOSTNAME: &str = "brr-shard-0-0.example.test";

impl Advertise {
    fn hostname(self) -> Option<&'static str> {
        match self {
            Advertise::Ip => None,
            Advertise::IpWithHostname | Advertise::Hostname => Some(GOLDEN_HOSTNAME),
        }
    }

    /// The commands that set Valkey up this way. Both settings are always
    /// sent, so nothing carries over from the script recorded before.
    fn valkey_setup(self) -> [Vec<&'static str>; 2] {
        let endpoint_type = match self {
            Advertise::Ip | Advertise::IpWithHostname => "ip",
            Advertise::Hostname => "hostname",
        };
        [
            vec![
                "CONFIG",
                "SET",
                "cluster-announce-hostname",
                self.hostname().unwrap_or(""),
            ],
            vec![
                "CONFIG",
                "SET",
                "cluster-preferred-endpoint-type",
                endpoint_type,
            ],
        ]
    }

    /// Set brr's one-node topology up this way.
    fn apply_to(self, node: &mut Node) {
        node.hostname = self.hostname().map(str::to_string);
        node.host = match self {
            Advertise::Ip | Advertise::IpWithHostname => {
                node.ip.expect("the golden node has an IP").to_string()
            }
            Advertise::Hostname => GOLDEN_HOSTNAME.to_string(),
        };
    }
}

/// The commands sent to both servers. Keys are `bench:<key>` from
/// [`TEST_ENTRIES`], loaded into Valkey by the recorder; `bench:{same}:*`
/// share a slot. Keep commands that change connection state or fail in ways
/// brr may not (`HELLO 3 4`) at the end of a script, so that a difference
/// cannot cascade into the replies after it.
const SCRIPTS: &[Script] = &[
    Script {
        name: "hello",
        resp3: false,
        advertise: Advertise::Ip,
        commands: &[
            "HELLO",
            "HELLO 2",
            "HELLO 3",
            "HELLO",
            "HELLO 4",
            "GET bench:missing",
            "HELLO 2",
            "HELLO 4",
            "GET bench:missing",
        ],
    },
    Script {
        name: "reads",
        resp3: true,
        advertise: Advertise::Ip,
        commands: &[
            "GET bench:key1",
            "GET bench:missing",
            "GET other:key1",
            "MGET bench:{same}:key1 bench:{same}:missing bench:{same}:key2",
            "MGET bench:key1",
            "GET bench:{same}:empty",
            "MGET bench:{same}:empty bench:{same}:missing",
            "EXISTS bench:{same}:empty",
            "EXISTS bench:key1 bench:key1 bench:missing",
            "EXISTS bench:missing",
            "PING",
            "PING hello",
            "ECHO hello",
            "READONLY",
            "READWRITE",
            "ASKING",
            "CLUSTER KEYSLOT bench:key1",
            "CLUSTER KEYSLOT bench:{same}:key1",
        ],
    },
    Script {
        name: "scan",
        resp3: true,
        advertise: Advertise::Ip,
        commands: &[
            "SCAN 0",
            "SCAN 0 COUNT 100",
            "SCAN 0 MATCH bench:{same}* COUNT 100",
            "SCAN 0 MATCH nomatch*",
        ],
    },
    Script {
        name: "cluster",
        resp3: true,
        advertise: Advertise::Ip,
        commands: &[
            "CLUSTER SLOTS",
            "CLUSTER SHARDS",
            "CLUSTER NODES",
            "CLUSTER INFO",
        ],
    },
    Script {
        name: "cluster-ip-hostname",
        resp3: true,
        advertise: Advertise::IpWithHostname,
        commands: &["CLUSTER SLOTS", "CLUSTER SHARDS", "CLUSTER NODES"],
    },
    Script {
        name: "cluster-hostname",
        resp3: true,
        advertise: Advertise::Hostname,
        commands: &["CLUSTER SLOTS", "CLUSTER SHARDS", "CLUSTER NODES"],
    },
    Script {
        name: "info",
        resp3: true,
        advertise: Advertise::Ip,
        commands: &[
            "INFO",
            "INFO server",
            "INFO SERVER",
            "INFO keyspace",
            "INFO server keyspace",
            "INFO nosuch",
            "INFO default",
            "INFO all",
            "INFO everything",
        ],
    },
    Script {
        name: "command",
        resp3: true,
        advertise: Advertise::Ip,
        commands: &["COMMAND DOCS get", "COMMAND DOCS nosuch"],
    },
    Script {
        name: "errors",
        resp3: true,
        advertise: Advertise::Ip,
        commands: &[
            "FOO",
            "foo bar",
            "GET",
            "GET a b",
            "GET nokeyspace",
            "MGET",
            "MGET bench:key1 bench:key2",
            "EXISTS bench:key1 bench:key2",
            "PING a b",
            "ECHO",
            "ECHO a b",
            "CLUSTER",
            "CLUSTER FOO",
            "CLUSTER KEYSLOT",
            "READONLY x",
            "SCAN",
            "SCAN abc",
            "SCAN 0 COUNT 0",
            "SCAN 0 COUNT abc",
            "SCAN 0 FOO",
            "COMMAND FOO",
            "HELLO abc",
            "HELLO 0",
            "EXISTS",
            "ASKING x",
            "READWRITE x",
            "cluster foo",
            "CLUSTER KEYSLOT a b",
            "CLUSTER SLOTS x",
            "SCAN 0 COUNT",
            "SCAN 0 COUNT -1",
            // `+5` and `005` are fewer than the 7 keys loaded, so that the page
            // shows whether the count was used.
            "SCAN 0 COUNT +5",
            "SCAN 0 COUNT 005",
            // brr's largest count, and the first one it rejects.
            "SCAN 0 COUNT 100000",
            "SCAN 0 COUNT 100001",
            "SCAN 0 COUNT 9223372036854775807",
            "SCAN 0 COUNT 18446744073709551615",
            "SCAN 0 MATCH",
            "SCAN 0 TYPE string",
            // Changes the keyspace on Valkey, so it comes after every
            // command that reads it.
            "SET scratch:x 1",
            "HELLO 3 4",
        ],
    },
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    Resp2,
    Resp3,
}

impl Protocol {
    fn name(self) -> &'static str {
        match self {
            Protocol::Resp2 => "resp2",
            Protocol::Resp3 => "resp3",
        }
    }
}

impl Script {
    fn protocols(&self) -> &'static [Protocol] {
        if self.resp3 {
            &[Protocol::Resp2, Protocol::Resp3]
        } else {
            &[Protocol::Resp2]
        }
    }

    /// The commands to send for `protocol`: RESP3 runs start with `HELLO 3`.
    fn commands(&self, protocol: Protocol) -> Vec<&'static str> {
        let mut commands = Vec::with_capacity(self.commands.len() + 1);
        if protocol == Protocol::Resp3 {
            commands.push("HELLO 3");
        }
        commands.extend_from_slice(self.commands);
        commands
    }
}

fn encode_commands(commands: &[&str]) -> Vec<u8> {
    let argvs: Vec<Vec<&str>> = commands
        .iter()
        .map(|command| command.split_whitespace().collect())
        .collect();
    encode_argvs(&argvs)
}

/// Commands given as argument lists, so an argument may be empty.
fn encode_argvs(argvs: &[Vec<&str>]) -> Vec<u8> {
    let mut out = Vec::new();
    for argv in argvs {
        out.extend_from_slice(format!("*{}\r\n", argv.len()).as_bytes());
        for arg in argv {
            out.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
        }
    }
    out
}

// What masking replaces each server's own values with. A reply that
// already contains one of these is reported (`DiffKind::Placeholder`), since
// it would compare equal to a masked value.
const NODE_ID: &str = "<node-id>";
const IP: &str = "<ip>";
const PORT: &str = "<port>";
const CPORT: &str = "<cport>";
const VERSION: &str = "<version>";
const CLIENT_ID: &str = "<client-id>";
const PLACEHOLDERS: [&str; 6] = [NODE_ID, IP, PORT, CPORT, VERSION, CLIENT_ID];

/// Values that differ between any two servers, replaced with placeholders
/// before comparing.
struct ServerFacts {
    node_id: String,
    ip: String,
    port: u16,
    version: String,
}

impl ServerFacts {
    /// Where `command`'s reply reports this server's own values, which differ
    /// between any two servers. Each is masked only at those paths and only
    /// when it is this server's value there (see [`frame::Mask`]), so a wrong
    /// node ID, address or version still shows as a difference.
    fn masks(&self, command: &str) -> Vec<frame::Mask> {
        let exact = |path: &'static str, value: &str, placeholder: &'static str| frame::Mask {
            path,
            expect: frame::Expect::Exact(value.to_string()),
            placeholder,
        };
        let words: Vec<String> = command
            .split_whitespace()
            .map(str::to_ascii_uppercase)
            .collect();
        match words
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["HELLO", ..] => vec![
                exact(".version", &self.version, VERSION),
                // The client ID counts the connections the server has
                // accepted, so it differs with what ran before.
                frame::Mask {
                    path: ".id",
                    expect: frame::Expect::PositiveInteger,
                    placeholder: CLIENT_ID,
                },
            ],
            // `[start, end, node, node...]`, each node
            // `[endpoint, port, id, metadata]`; the metadata has the IP when
            // the endpoint is the hostname.
            ["CLUSTER", "SLOTS"] => vec![
                exact("[*][*][0]", &self.ip, IP),
                exact("[*][*][1]", &self.port.to_string(), PORT),
                exact("[*][*][2]", &self.node_id, NODE_ID),
                exact("[*][*][3].ip", &self.ip, IP),
            ],
            ["CLUSTER", "SHARDS"] => vec![
                exact("[*].nodes[*].id", &self.node_id, NODE_ID),
                exact("[*].nodes[*].port", &self.port.to_string(), PORT),
                exact("[*].nodes[*].ip", &self.ip, IP),
                exact("[*].nodes[*].endpoint", &self.ip, IP),
            ],
            _ => Vec::new(),
        }
    }

    /// One `CLUSTER NODES` line (`id addr flags master ping pong epoch
    /// link slots...`) with this server's node ID and its address masked,
    /// each only when it is exactly this server's value. The address keeps
    /// its shape (`<ip>:<port>@<cport>[,hostname]`), so a missing cluster bus
    /// port still shows.
    fn mask_nodes_line(&self, line: &str) -> String {
        let mut columns: Vec<String> = line.split(' ').map(str::to_string).collect();
        if columns.len() < 8 {
            return line.to_string();
        }
        for column in [0, 3] {
            if columns[column] == self.node_id {
                columns[column] = NODE_ID.to_string();
            }
        }
        columns[1] = self.mask_nodes_address(&columns[1]);
        columns.join(" ")
    }

    /// `ip:port[@cport][,hostname]` with this server's ip, port and cluster
    /// bus port (port + 10000) masked; anything else is left as it is.
    fn mask_nodes_address(&self, address: &str) -> String {
        let (endpoint, hostname) = match address.split_once(',') {
            Some((endpoint, hostname)) => (endpoint, Some(hostname)),
            None => (address, None),
        };
        let (ip_port, cport) = match endpoint.split_once('@') {
            Some((ip_port, cport)) => (ip_port, Some(cport)),
            None => (endpoint, None),
        };
        if ip_port != format!("{}:{}", self.ip, self.port) {
            return address.to_string();
        }
        let mut masked = format!("{IP}:{PORT}");
        if let Some(cport) = cport {
            masked.push('@');
            if cport == (u32::from(self.port) + 10_000).to_string() {
                masked.push_str(CPORT);
            } else {
                masked.push_str(cport);
            }
        }
        if let Some(hostname) = hostname {
            masked.push(',');
            masked.push_str(hostname);
        }
        masked
    }

    fn read(dir: &Path) -> Self {
        let path = dir.join("server.txt");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|err| panic!("{}: {err}; re-record", path.display()));
        let fields: BTreeMap<&str, &str> = text
            .lines()
            .filter_map(|line| line.split_once('='))
            .collect();
        let get = |key: &str| -> String {
            fields
                .get(key)
                .unwrap_or_else(|| panic!("{}: no `{key}`; re-record", path.display()))
                .to_string()
        };
        ServerFacts {
            node_id: get("node_id"),
            ip: get("ip"),
            port: get("port")
                .parse()
                .unwrap_or_else(|err| panic!("{}: bad `port`: {err}", path.display())),
            version: get("version"),
        }
    }
}

/// The node brr's test state advertises.
const BRR_ADDR: &str = "127.0.0.1:6379";

fn brr_facts() -> ServerFacts {
    ServerFacts {
        node_id: BRR_ADDR.to_string(),
        ip: "127.0.0.1".to_string(),
        port: 6379,
        version: env!("CARGO_PKG_VERSION").to_string(),
    }
}

/// A difference brr accepts, on purpose or as recorded in an issue.
struct Divergence {
    /// Glob over the Valkey version the recording came from.
    versions: &'static str,
    /// Glob over the command text, as written in [`SCRIPTS`].
    command: &'static str,
    /// Glob over the path of the difference within the reply.
    path: &'static str,
    kind: DiffKind,
    /// Exactly what brr sends there, as the failure message prints it, so
    /// that an entry excuses this difference and not every later change at
    /// the same place. A [`DiffKind::Keys`] difference prints the key names
    /// and each entry the other side lacks, with its value.
    brr: &'static str,
    why: &'static str,
}

impl Divergence {
    fn covers(&self, found: &Found) -> bool {
        // A missing or extra reply, or a reply that already holds a mask
        // placeholder, means the comparison itself cannot be trusted.
        !matches!(found.diff.kind, DiffKind::Count | DiffKind::Placeholder)
            && self.kind == found.diff.kind
            && frame::glob(self.versions, &found.version)
            && frame::glob(self.command, found.command)
            && frame::glob_path(self.path, &found.diff.path)
            && self.brr == found.diff.brr
    }
}

const DIVERGENCES: &[Divergence] = &[
    // ---- Intended: brr is a read-only store of keyspace-prefixed keys. ----
    Divergence {
        versions: "*",
        command: "GET nokeyspace",
        path: "",
        kind: DiffKind::Type,
        brr: "-ERR invalid key format: missing keyspace prefix",
        why: "brr keys are `keyspace:key`; a key without a keyspace is an error (docs/integration/valkey-api.md)",
    },
    Divergence {
        versions: "*",
        command: "SET scratch:x 1",
        path: "",
        kind: DiffKind::Type,
        brr: "-ERR unknown command 'SET'",
        why: "brr is read-only; writes are unknown commands",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT 100001",
        path: "",
        kind: DiffKind::Type,
        brr: "-ERR SCAN COUNT exceeds maximum 100000",
        why: "brr caps SCAN COUNT at 100000 (docs/specs/resp-protocol-server.md); Valkey takes any positive i64",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT 9223372036854775807",
        path: "",
        kind: DiffKind::Type,
        brr: "-ERR SCAN COUNT exceeds maximum 100000",
        why: "brr caps SCAN COUNT at 100000 (docs/specs/resp-protocol-server.md); Valkey takes any positive i64",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT 18446744073709551615",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR SCAN COUNT exceeds maximum 100000",
        why: "brr's cap on SCAN COUNT rejects it; Valkey rejects it because it is not an i64",
    },
    Divergence {
        versions: "*",
        command: "COMMAND DOCS get",
        path: "",
        kind: DiffKind::Length,
        brr: "0 elements: *0[]",
        why: "brr has no command docs and replies with an empty map (RESP2: empty array)",
    },
    Divergence {
        versions: "*",
        command: "COMMAND DOCS get",
        path: "",
        kind: DiffKind::Keys,
        brr: "[]",
        why: "brr has no command docs and replies with an empty map",
    },
    Divergence {
        versions: "*",
        command: "INFO",
        path: "",
        kind: DiffKind::Keys,
        brr: "sections [\"Server\", \"Keyspace\", \"Reconciliation\"]",
        why: "brr sends Server, Keyspace and its own Reconciliation section; Valkey's other sections describe internals brr does not have",
    },
    Divergence {
        versions: "*",
        command: "INFO*",
        path: "Reconciliation[extra]",
        kind: DiffKind::Keys,
        brr: "[\"status\", \"keyspaces_ready\", \"keyspaces_updating\", \"keyspaces_degraded\", \"keyspaces_error\", \"keyspaces_initializing\"]",
        why: "brr's own Reconciliation section (its values are brr's own, which test_simple_commands checks)",
    },
    Divergence {
        versions: "9.2*",
        command: "HELLO*",
        path: ".modules",
        kind: DiffKind::Length,
        brr: "0 elements: *0[]",
        why: "Valkey 9.2 images load the lua module; brr has no modules",
    },
    Divergence {
        versions: "8.0*",
        command: "HELLO*",
        path: "",
        kind: DiffKind::Keys,
        brr: "[\"server\", \"version\", \"proto\", \"id\", \"mode\", \"role\", \"modules\", \"availability_zone\"] with $\"availability_zone\" $\"golden-az\"",
        why: "Valkey 8.0 reports the availability zone only in INFO; brr follows 9.2, which also sends it in HELLO",
    },
    // ---- Intended: cluster metadata brr does not have. ----
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SHARDS",
        path: "[*]",
        kind: DiffKind::Keys,
        brr: "[\"slots\", \"nodes\"]",
        why: "no shard id (Valkey 9.2+): brr has no stable shard identity to report, and clients route without it",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER INFO",
        path: "cluster_current_epoch",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER INFO",
        path: "cluster_my_epoch",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER INFO",
        path: "cluster_stats_*",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER INFO",
        path: "total_cluster_links_*",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER INFO",
        path: "cluster_nodes_*",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER INFO",
        path: "cluster_voting_nodes_*",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER INFO",
        path: "cluster_config_*",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER INFO",
        path: "cluster_io_*",
        kind: DiffKind::Missing,
        brr: "",
        why: "brr reports the CLUSTER INFO fields about slot health and size; the rest describe the cluster bus and config epochs, which brr does not have",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER NODES",
        path: "line0.column6",
        kind: DiffKind::Value,
        brr: "1",
        why: "brr has no config epochs; it reports its shard index + 1 as the config epoch",
    },
    // ---- #60: CLUSTER SHARDS and SLOTS nodes lack the availability zone. ----
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SHARDS",
        path: "[*].nodes[*]",
        kind: DiffKind::Keys,
        brr: "[\"id\", \"port\", \"ip\", \"endpoint\", \"role\", \"replication-offset\", \"health\"]",
        why: "#60: node entries lack Valkey 9.2's availability zone",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SHARDS",
        path: "[*].nodes[*]",
        kind: DiffKind::Keys,
        brr: "[\"id\", \"port\", \"ip\", \"endpoint\", \"hostname\", \"role\", \"replication-offset\", \"health\"]",
        why: "#60: node entries lack Valkey 9.2's availability zone",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SLOTS",
        path: "[*][*][3]",
        kind: DiffKind::Length,
        brr: "0 elements: *0[]",
        why: "#60: node entries lack Valkey 9.2's availability zone",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SLOTS",
        path: "[*][*][3]",
        kind: DiffKind::Keys,
        brr: "[]",
        why: "#60: node entries lack Valkey 9.2's availability zone",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SLOTS",
        path: "[*][*][3]",
        kind: DiffKind::Keys,
        brr: "[\"hostname\"]",
        why: "#60: node entries lack Valkey 9.2's availability zone",
    },
    Divergence {
        versions: "9.2*",
        command: "CLUSTER SLOTS",
        path: "[*][*][3]",
        kind: DiffKind::Keys,
        brr: "[\"ip\"]",
        why: "#60: node entries lack Valkey 9.2's availability zone",
    },
    // ---- Intended: no cluster bus port. ----
    Divergence {
        versions: "*",
        command: "CLUSTER NODES",
        path: "line*.column1",
        kind: DiffKind::Value,
        brr: "<ip>:<port>@0",
        why: "brr has no cluster bus, so it reports bus port 0, as Valkey does for a node without one",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER NODES",
        path: "line*.column1",
        kind: DiffKind::Value,
        brr: "<ip>:<port>@0,brr-shard-0-0.example.test",
        why: "brr has no cluster bus, so it reports bus port 0, as Valkey does for a node without one",
    },
    // ---- #53: INFO section selection. ----
    Divergence {
        versions: "*",
        command: "INFO all",
        path: "",
        kind: DiffKind::Keys,
        brr: "sections []",
        why: "#53: INFO all replies with an empty string",
    },
    Divergence {
        versions: "*",
        command: "INFO default",
        path: "",
        kind: DiffKind::Keys,
        brr: "sections []",
        why: "#53: INFO default replies with an empty string",
    },
    Divergence {
        versions: "*",
        command: "INFO everything",
        path: "",
        kind: DiffKind::Keys,
        brr: "sections []",
        why: "#53: INFO everything replies with an empty string",
    },
    Divergence {
        versions: "*",
        command: "INFO server keyspace",
        path: "",
        kind: DiffKind::Keys,
        brr: "sections [\"Server\"]",
        why: "#53: only the first of several INFO sections is returned",
    },
    // ---- #54: how brr identifies itself in HELLO and INFO. ----
    Divergence {
        versions: "*",
        command: "HELLO*",
        path: ".server",
        kind: DiffKind::Value,
        brr: "$\"brr\"",
        why: "#54: HELLO reports server brr",
    },
    Divergence {
        versions: "*",
        command: "INFO*",
        path: "Server.*",
        kind: DiffKind::Missing,
        brr: "",
        why: "#54: INFO server lacks Valkey's identity fields",
    },
    Divergence {
        versions: "*",
        command: "INFO*",
        path: "Server[extra]",
        kind: DiffKind::Keys,
        brr: "[\"brr_version\", \"brr_name\", \"brr_mode\"]",
        why: "#54: INFO server sends brr's own identity fields",
    },
    Divergence {
        versions: "*",
        command: "INFO*",
        path: "Keyspace.*",
        kind: DiffKind::Missing,
        brr: "",
        why: "#54: INFO keyspace has no db0 line",
    },
    Divergence {
        versions: "*",
        command: "INFO*",
        path: "Keyspace[extra]",
        kind: DiffKind::Keys,
        brr: "[\"keyspace_count\", \"total_sst_files\", \"total_dataset_size_bytes\", \"total_dataset_size_human\"]",
        why: "#54: INFO keyspace sends brr's own fields",
    },
    // ---- #55: error text differs from Valkey's. ----
    Divergence {
        versions: "*",
        command: "FOO",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR unknown command 'FOO'",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "foo bar",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR unknown command 'FOO'",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "GET",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'GET' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "GET a b",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'GET' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "MGET",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'MGET' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "ECHO",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'ECHO' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "ECHO a b",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'ECHO' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "SCAN",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'SCAN' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 FOO",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR syntax error: unexpected argument 'FOO'",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'CLUSTER' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER FOO",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR unknown CLUSTER subcommand 'FOO'",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER KEYSLOT",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'CLUSTER KEYSLOT' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "EXISTS",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'EXISTS' command",
        why: "as #55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "cluster foo",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR unknown CLUSTER subcommand 'FOO'",
        why: "as #55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER KEYSLOT a b",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR wrong number of arguments for 'CLUSTER KEYSLOT' command",
        why: "#55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR syntax error: COUNT requires a numeric argument",
        why: "as #55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT -1",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR value is not an integer or out of range",
        why: "as #55: error text differs",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 MATCH",
        path: "",
        kind: DiffKind::Value,
        brr: "-ERR syntax error: MATCH requires a pattern argument",
        why: "as #55: error text differs",
    },
    // ---- #56: arguments Valkey rejects and brr accepts. ----
    Divergence {
        versions: "*",
        command: "PING a b",
        path: "",
        kind: DiffKind::Type,
        brr: "$\"a\"",
        why: "#56: brr accepts the arguments",
    },
    Divergence {
        versions: "*",
        command: "READONLY x",
        path: "",
        kind: DiffKind::Type,
        brr: "+OK",
        why: "#56: brr accepts the arguments",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT 0",
        path: "",
        kind: DiffKind::Type,
        brr: "*2[$\"290271069732865\", *1[$\"bench:key1\"]]",
        why: "#56: brr accepts the arguments (the cursor is brr's encoding for the \
              test state; update it here if that encoding changes)",
    },
    Divergence {
        versions: "*",
        command: "HELLO 3 4",
        path: "",
        kind: DiffKind::Type,
        brr: "%8[$\"server\", $\"brr\", $\"version\", $\"<version>\", $\"proto\", :3, $\"id\", :<client-id>, $\"mode\", $\"cluster\", $\"role\", $\"master\", $\"modules\", *0[], $\"availability_zone\", $\"golden-az\"]",
        why: "#56: brr accepts the arguments",
    },
    Divergence {
        versions: "*",
        command: "COMMAND FOO",
        path: "",
        kind: DiffKind::Type,
        brr: "*0[]",
        why: "#56: brr accepts the arguments",
    },
    Divergence {
        versions: "*",
        command: "ASKING x",
        path: "",
        kind: DiffKind::Type,
        brr: "+OK",
        why: "#56: brr accepts the arguments",
    },
    Divergence {
        versions: "*",
        command: "READWRITE x",
        path: "",
        kind: DiffKind::Type,
        brr: "+OK",
        why: "#56: brr accepts the arguments",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER SLOTS x",
        path: "",
        kind: DiffKind::Type,
        brr: "*1[*3[:0, :16383, *4[$\"127.0.0.1\", :6379, $\"127.0.0.1:6379\", *0[]]]]",
        why: "as #56: brr accepts the arguments (RESP2)",
    },
    Divergence {
        versions: "*",
        command: "CLUSTER SLOTS x",
        path: "",
        kind: DiffKind::Type,
        brr: "*1[*3[:0, :16383, *4[$\"127.0.0.1\", :6379, $\"127.0.0.1:6379\", %0[]]]]",
        why: "as #56: brr accepts the arguments (RESP3)",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT +5",
        path: "",
        kind: DiffKind::Type,
        brr: "*2[$\"290271069732869\", *5[$\"bench:key1\", $\"bench:key2\", $\"bench:key3\", $\"bench:{same}:empty\", $\"bench:{same}:key1\"]]",
        why: "as #56: brr accepts the arguments (the cursor is brr's encoding for the \
              test state; update it here if that encoding changes)",
    },
    Divergence {
        versions: "*",
        command: "SCAN 0 COUNT 005",
        path: "",
        kind: DiffKind::Type,
        brr: "*2[$\"290271069732869\", *5[$\"bench:key1\", $\"bench:key2\", $\"bench:key3\", $\"bench:{same}:empty\", $\"bench:{same}:key1\"]]",
        why: "as #56: brr accepts the arguments (the cursor is brr's encoding for the \
              test state; update it here if that encoding changes)",
    },
    // ---- Options brr does not implement. ----
    Divergence {
        versions: "*",
        command: "SCAN 0 TYPE string",
        path: "",
        kind: DiffKind::Type,
        brr: "-ERR syntax error: unexpected argument 'TYPE'",
        why: "brr has no SCAN TYPE option; every value it holds is a string",
    },
];

/// INFO fields brr sends with the same name as Valkey. A difference at one of
/// these is never excused, so the broad `Server.*` entry above (Valkey fields
/// brr omits, #54) cannot hide brr dropping one of them.
const SHARED_INFO_FIELDS: &[&str] = &[
    "Server.process_id",
    "Server.uptime_in_seconds",
    "Server.availability_zone",
];

/// INFO fields whose numeric values differ between any two processes, so
/// only their shape is compared; every other shared INFO value is compared
/// exactly.
const PER_PROCESS_INFO_FIELDS: &[&str] = &[
    "Server.process_id",
    "Server.uptime_in_seconds",
    "Server.uptime_in_days",
    "Server.server_time_usec",
    "Server.lru_clock",
];

/// The availability zone both servers run in, so that the fields that report
/// it (HELLO on Valkey 9.2+, INFO server) are compared. The recording script
/// starts Valkey with the same zone.
const GOLDEN_ZONE: &str = "golden-az";

/// One difference, with where it was found.
struct Found {
    version: String,
    script: &'static str,
    protocol: Protocol,
    command: &'static str,
    diff: Diff,
}

impl Found {
    /// This difference as one line of `testdata/valkey/excused.txt`.
    fn occurrence(&self) -> String {
        format!(
            "{}\t{}\t{}\t{}\t{:?}\t{}",
            self.version,
            self.script,
            self.protocol.name(),
            self.command,
            self.diff.kind,
            self.diff.path
        )
    }
}

impl std::fmt::Display for Found {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "valkey {} · {} · {} · `{}` · {:?} at `{}`\n    valkey: {}\n    brr:    {}",
            self.version,
            self.script,
            self.protocol.name(),
            self.command,
            self.diff.kind,
            self.diff.path,
            self.diff.valkey,
            self.diff.brr,
        )
    }
}

/// Compare the replies to one script, each with its server's own values
/// masked. A missing or extra reply is a [`DiffKind::Count`] difference,
/// reported with an empty command; a reply that already contains a mask
/// placeholder is a [`DiffKind::Placeholder`] one. Neither can be excused.
fn compare_script(
    commands: &[&'static str],
    valkey: &mut [Frame],
    brr: &mut [Frame],
    valkey_facts: &ServerFacts,
) -> Vec<(&'static str, Diff)> {
    let mut found = Vec::new();
    if brr.len() != valkey.len() {
        found.push((
            "",
            Diff {
                path: String::new(),
                kind: DiffKind::Count,
                valkey: valkey.len().to_string(),
                brr: brr.len().to_string(),
            },
        ));
    }
    for ((command, valkey_reply), brr_reply) in commands.iter().zip(valkey).zip(brr) {
        let holds = |reply: &Frame| -> Vec<&str> {
            PLACEHOLDERS
                .into_iter()
                .filter(|placeholder| reply.contains(placeholder.as_bytes()))
                .collect()
        };
        let (in_valkey, in_brr) = (holds(valkey_reply), holds(brr_reply));
        if !in_valkey.is_empty() || !in_brr.is_empty() {
            found.push((
                *command,
                Diff {
                    path: String::new(),
                    kind: DiffKind::Placeholder,
                    valkey: in_valkey.join(" "),
                    brr: in_brr.join(" "),
                },
            ));
        }
        frame::mask(valkey_reply, "", &valkey_facts.masks(command));
        frame::mask(brr_reply, "", &brr_facts().masks(command));
        let mut diffs = Vec::new();
        compare_reply(command, valkey_reply, brr_reply, valkey_facts, &mut diffs);
        found.extend(diffs.into_iter().map(|diff| (*command, diff)));
    }
    found
}

/// Compare one reply, choosing the rule for the command.
fn compare_reply(
    command: &str,
    valkey: &Frame,
    brr: &Frame,
    valkey_facts: &ServerFacts,
    out: &mut Vec<Diff>,
) {
    let words: Vec<String> = command
        .split_whitespace()
        .map(str::to_ascii_uppercase)
        .collect();
    let both_text = valkey.text_payload().is_some() && brr.text_payload().is_some();
    if valkey.kind() != brr.kind() {
        frame::diff(valkey, brr, "", out);
        return;
    }
    match words
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["SCAN", ..] if valkey.kind() == b'*' => compare_scan(valkey, brr, out),
        ["CLUSTER", "NODES"] if both_text => compare_cluster_nodes(
            valkey.text_payload().unwrap(),
            brr.text_payload().unwrap(),
            valkey_facts,
            out,
        ),
        ["CLUSTER", "INFO"] if both_text => compare_info(
            valkey.text_payload().unwrap(),
            brr.text_payload().unwrap(),
            false,
            out,
        ),
        ["INFO", ..] if both_text => compare_info(
            valkey.text_payload().unwrap(),
            brr.text_payload().unwrap(),
            true,
            out,
        ),
        _ => frame::diff(valkey, brr, "", out),
    }
}

/// SCAN: the same cursor and the same keys; the order of keys within a page
/// is the server's hash order and may differ.
fn compare_scan(valkey: &Frame, brr: &Frame, out: &mut Vec<Diff>) {
    // Frames, not their printed form, so keys are compared byte for byte.
    let page = |reply: &Frame| -> Option<(Frame, Vec<Frame>)> {
        let Frame::Agg(b'*', Some(items)) = reply else {
            return None;
        };
        let [cursor, Frame::Agg(b'*', Some(keys))] = items.as_slice() else {
            return None;
        };
        let mut keys = keys.clone();
        keys.sort();
        Some((cursor.clone(), keys))
    };
    let show = |(cursor, keys): &(Frame, Vec<Frame>)| {
        let keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
        format!("({cursor}, {keys:?})")
    };
    match (page(valkey), page(brr)) {
        (Some(valkey_page), Some(brr_page)) => {
            if valkey_page != brr_page {
                out.push(Diff {
                    path: String::new(),
                    kind: DiffKind::Value,
                    valkey: show(&valkey_page),
                    brr: show(&brr_page),
                });
            }
        }
        _ => frame::diff(valkey, brr, "", out),
    }
}

/// CLUSTER NODES: line for line, with each server's own values masked.
fn compare_cluster_nodes(valkey: &str, brr: &str, valkey_facts: &ServerFacts, out: &mut Vec<Diff>) {
    let brr_facts = brr_facts();
    let valkey_lines: Vec<String> = valkey
        .lines()
        .map(|l| valkey_facts.mask_nodes_line(l))
        .collect();
    let brr_lines: Vec<String> = brr.lines().map(|l| brr_facts.mask_nodes_line(l)).collect();
    if valkey_lines.len() != brr_lines.len() {
        out.push(Diff {
            path: String::new(),
            kind: DiffKind::Length,
            valkey: format!("{valkey_lines:?}"),
            brr: format!("{brr_lines:?}"),
        });
    }
    for (i, (v, b)) in valkey_lines.iter().zip(&brr_lines).enumerate() {
        let valkey_columns: Vec<&str> = v.split(' ').collect();
        let brr_columns: Vec<&str> = b.split(' ').collect();
        for (column, (vc, bc)) in valkey_columns.iter().zip(&brr_columns).enumerate() {
            if vc != bc {
                out.push(Diff {
                    path: format!("line{i}.column{column}"),
                    kind: DiffKind::Value,
                    valkey: vc.to_string(),
                    brr: bc.to_string(),
                });
            }
        }
        if valkey_columns.len() != brr_columns.len() {
            out.push(Diff {
                path: format!("line{i}"),
                kind: DiffKind::Length,
                valkey: v.clone(),
                brr: b.clone(),
            });
        }
    }
    // Valkey ends every line, the last included, with a bare LF.
    let lf_lines = |text: &str| {
        text.is_empty() || (text.ends_with('\n') && !text.contains('\r') && !text.contains("\n\n"))
    };
    if lf_lines(valkey) != lf_lines(brr) {
        out.push(Diff {
            path: "line-endings".to_string(),
            kind: DiffKind::Layout,
            valkey: format!("{valkey:?}"),
            brr: format!("{brr:?}"),
        });
    }
}

/// An INFO-style reply: `# Section` headers (INFO only), `field:value`
/// lines, a blank line between sections, every line ending in `\r\n`.
struct InfoText<'a> {
    /// `(section, fields)` in order; CLUSTER INFO has one unnamed section.
    sections: Vec<(&'a str, Vec<(&'a str, &'a str)>)>,
}

impl<'a> InfoText<'a> {
    /// Parse `text`, or describe how it breaks Valkey's layout.
    fn parse(text: &'a str, sectioned: bool) -> Result<Self, String> {
        let mut sections: Vec<(&str, Vec<(&str, &str)>)> = Vec::new();
        if text.is_empty() {
            return Ok(InfoText { sections });
        }
        let body = text.strip_suffix("\r\n").ok_or("does not end in CRLF")?;
        if body.ends_with("\r\n") {
            return Err("ends with a blank line".to_string());
        }
        let blocks: Vec<&str> = body.split("\r\n\r\n").collect();
        if !sectioned && blocks.len() > 1 {
            return Err("has a blank line".to_string());
        }
        for block in blocks {
            let mut lines = block.split("\r\n");
            let name = if sectioned {
                let header = lines.next().unwrap_or_default();
                header
                    .strip_prefix("# ")
                    .ok_or_else(|| format!("section starts with {header:?}, not `# Name`"))?
            } else {
                ""
            };
            let mut fields = Vec::new();
            for line in lines {
                if line.contains('\n') || line.contains('\r') {
                    return Err(format!("line {line:?} has a bare CR or LF"));
                }
                let field = line
                    .split_once(':')
                    .ok_or_else(|| format!("line {line:?} is not `field:value`"))?;
                fields.push(field);
            }
            sections.push((name, fields));
        }
        Ok(InfoText { sections })
    }
}

/// INFO and CLUSTER INFO. brr implements a subset of Valkey's fields, so:
/// the layout must match; every field brr sends that Valkey also sends must
/// be in the same section, in the same order, and have the same value
/// (except a [`PER_PROCESS_INFO_FIELDS`] value, which need only stay
/// numeric); the fields brr sends that Valkey does not are one
/// [`DiffKind::Keys`] difference per section (`Server[extra]`), listing them
/// in brr's order; a Valkey field brr omits is a
/// [`DiffKind::Missing`] one, except in a section brr does not send at all,
/// which the section list already reports.
fn compare_info(valkey: &str, brr: &str, sectioned: bool, out: &mut Vec<Diff>) {
    let valkey_info = InfoText::parse(valkey, sectioned)
        .unwrap_or_else(|err| panic!("recorded Valkey reply {err}: {valkey:?}"));
    let brr_info = match InfoText::parse(brr, sectioned) {
        Ok(info) => info,
        Err(err) => {
            out.push(Diff {
                path: String::new(),
                kind: DiffKind::Layout,
                valkey: format!("{valkey:?}"),
                brr: format!("{err}: {brr:?}"),
            });
            return;
        }
    };
    let names = |info: &InfoText<'_>| {
        info.sections
            .iter()
            .map(|(name, _)| name.to_string())
            .collect::<Vec<_>>()
    };
    if names(&valkey_info) != names(&brr_info) {
        out.push(Diff {
            path: String::new(),
            kind: DiffKind::Keys,
            valkey: format!("sections {:?}", names(&valkey_info)),
            brr: format!("sections {:?}", names(&brr_info)),
        });
    }
    for (section, valkey_fields) in &valkey_info.sections {
        let prefix = if sectioned {
            format!("{section}.")
        } else {
            String::new()
        };
        let brr_section = brr_info
            .sections
            .iter()
            .find(|(name, _)| name == section)
            .map(|(_, fields)| fields.as_slice());
        let brr_fields = brr_section.unwrap_or_default();
        for (field, value) in valkey_fields {
            match brr_fields.iter().find(|(f, _)| f == field) {
                // A section brr does not send at all is a section-list
                // difference, reported above, not one per field.
                None if brr_section.is_some() => out.push(Diff {
                    path: format!("{prefix}{field}"),
                    kind: DiffKind::Missing,
                    valkey: format!("{field}:{value}"),
                    brr: String::new(),
                }),
                Some((_, brr_value)) if !sectioned && brr_value != value => out.push(Diff {
                    path: format!("{prefix}{field}"),
                    kind: DiffKind::Value,
                    valkey: (*value).to_string(),
                    brr: (*brr_value).to_string(),
                }),
                // A per-process INFO value (uptime, process ID) differs
                // between any two servers, so it need only stay a number.
                // Every other shared value must match exactly.
                Some((_, brr_value))
                    if sectioned
                        && if PER_PROCESS_INFO_FIELDS.contains(&format!("{prefix}{field}").as_str())
                        {
                            !is_number(brr_value)
                        } else {
                            brr_value != value
                        } =>
                {
                    out.push(Diff {
                        path: format!("{prefix}{field}"),
                        kind: DiffKind::Value,
                        valkey: (*value).to_string(),
                        brr: (*brr_value).to_string(),
                    });
                }
                _ => {}
            }
        }
        let shared: Vec<&str> = valkey_fields
            .iter()
            .map(|(f, _)| *f)
            .filter(|f| brr_fields.iter().any(|(bf, _)| bf == f))
            .collect();
        let brr_shared: Vec<&str> = brr_fields
            .iter()
            .map(|(f, _)| *f)
            .filter(|f| shared.contains(f))
            .collect();
        if shared != brr_shared {
            out.push(Diff {
                path: format!("{}[order]", prefix.trim_end_matches('.')),
                kind: DiffKind::Keys,
                valkey: format!("{shared:?}"),
                brr: format!("{brr_shared:?}"),
            });
        }
    }
    for (section, brr_fields) in &brr_info.sections {
        let prefix = if sectioned {
            format!("{section}.")
        } else {
            String::new()
        };
        // The fields brr sends that Valkey does not, in brr's order, as one
        // difference per section (a section only brr has included), so that
        // an entry pins their names and order. Their values are brr's own,
        // which `test_simple_commands` checks.
        let valkey_fields = valkey_info
            .sections
            .iter()
            .find(|(name, _)| name == section)
            .map(|(_, fields)| fields.as_slice())
            .unwrap_or_default();
        let extra: Vec<&str> = brr_fields
            .iter()
            .map(|(field, _)| *field)
            .filter(|field| !valkey_fields.iter().any(|(f, _)| f == field))
            .collect();
        if !extra.is_empty() {
            out.push(Diff {
                path: format!("{}[extra]", prefix.trim_end_matches('.')),
                kind: DiffKind::Keys,
                valkey: String::new(),
                brr: format!("{extra:?}"),
            });
        }
    }
}

fn is_number(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

fn golden_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/valkey")
}

fn golden_file(dir: &Path, script: &Script, protocol: Protocol) -> PathBuf {
    dir.join(format!("{}.{}.resp", script.name, protocol.name()))
}

/// The commands a recording answered, one per line, written next to it.
fn commands_file(dir: &Path, script: &Script, protocol: Protocol) -> PathBuf {
    dir.join(format!("{}.{}.commands", script.name, protocol.name()))
}

fn commands_text(script: &Script, protocol: Protocol) -> String {
    let setup = match script.advertise {
        Advertise::Ip => String::new(),
        // Not part of the recording, but a recording made with other
        // settings is as stale as one of other commands.
        advertise => advertise
            .valkey_setup()
            .iter()
            .map(|argv| format!("# after {}\n", argv.join(" ")))
            .collect(),
    };
    script
        .commands(protocol)
        .iter()
        .fold(setup, |text, command| text + command + "\n")
}

/// The dataset loaded before each recording, one `key value` per line.
fn dataset_text() -> String {
    TEST_ENTRIES
        .iter()
        .map(|(key, value)| {
            format!(
                "{TEST_KEYSPACE}:{} {}\n",
                std::str::from_utf8(key).unwrap(),
                std::str::from_utf8(value).unwrap()
            )
        })
        .collect()
}

/// Fail unless the recordings in `dir` answered exactly today's
/// [`SCRIPTS`] over today's dataset: a script or [`TEST_ENTRIES`] edited
/// without re-recording would otherwise compare brr's reply to one command
/// with Valkey's reply to another.
fn assert_recorded_inputs_current(dir: &Path) {
    let read = |path: PathBuf| {
        std::fs::read_to_string(&path)
            .unwrap_or_else(|err| panic!("{}: {err}; re-record", path.display()))
    };
    // Divergences and excused.txt key on the directory name, the masks on
    // server.txt's version, so the two must agree.
    assert_eq!(
        dir.file_name().and_then(|name| name.to_str()),
        Some(ServerFacts::read(dir).version.as_str()),
        "{}: directory name and recorded version differ; re-record",
        dir.display()
    );
    assert_eq!(
        read(dir.join("dataset.txt")),
        dataset_text(),
        "{}: recorded over another dataset; re-record",
        dir.display()
    );
    // Every recording on disk must belong to a script that still exists.
    let expected: Vec<PathBuf> = SCRIPTS
        .iter()
        .flat_map(|script| {
            script.protocols().iter().flat_map(|&protocol| {
                [
                    golden_file(dir, script, protocol),
                    commands_file(dir, script, protocol),
                ]
            })
        })
        .collect();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let is_recording = path
            .extension()
            .is_some_and(|ext| ext == "resp" || ext == "commands");
        assert!(
            !is_recording || expected.contains(&path),
            "{}: no script records this any more; delete it",
            path.display()
        );
    }
    for script in SCRIPTS {
        for &protocol in script.protocols() {
            assert_eq!(
                read(commands_file(dir, script, protocol)),
                commands_text(script, protocol),
                "{} {}: recorded with other commands; re-record",
                script.name,
                protocol.name()
            );
        }
    }
}

/// brr's test state for the golden scripts: [`TEST_ENTRIES`] served by one
/// node at [`BRR_ADDR`] owning every slot, which knows it is that node (so
/// CLUSTER NODES marks it `myself`, as production does) and advertises itself
/// as `advertise` says.
async fn golden_state(advertise: Advertise) -> (Arc<ServerState>, tempfile::TempDir) {
    let (mut state, tmp) = make_state_with_data().await;
    let manager = TopologyManager::new(None, BRR_ADDR.parse().unwrap()).unwrap();
    let mut shards = manager.current().shards.clone();
    advertise.apply_to(&mut shards[0].primary);
    manager.topology_swap().store(Arc::new(
        Topology::new(shards, crate::config::DEFAULT_NUM_SLOT_GROUPS).unwrap(),
    ));
    state.topology_manager = manager;
    state.local_node_id = Some(BRR_ADDR.to_string());
    state.availability_zone = Some(GOLDEN_ZONE.to_string());
    (Arc::new(state), tmp)
}

async fn brr_replies(state: &Arc<ServerState>, commands: &[&str]) -> Vec<u8> {
    let (mut client, server) = spawn_uring_handler(Arc::clone(state)).await;
    let BufResult(result, _) = client.write_all(encode_commands(commands)).await;
    result.unwrap();
    client.shutdown().await.unwrap();
    let data = uring_read_to_eof(&mut client, Duration::from_secs(5)).await;
    server.await.unwrap();
    data
}

/// The reader accepts only what the RESP3 specification allows (less
/// attributes and streamed types, which Valkey does not send), so a
/// malformed reply from brr cannot compare equal to a well-formed one.
#[test]
fn parser_accepts_only_valid_resp() {
    let valid: &[&[u8]] = &[
        b"+OK\r\n",
        b"+\r\n",
        b"-ERR bad\r\n",
        b":0\r\n",
        b":-5\r\n",
        b":+5\r\n",
        b":9223372036854775807\r\n",
        b":-9223372036854775808\r\n",
        b"_\r\n",
        b",1.5\r\n",
        b",-1\r\n",
        b",1e10\r\n",
        b",1.5E-3\r\n",
        b",inf\r\n",
        b",-inf\r\n",
        b",nan\r\n",
        b"#t\r\n",
        b"#f\r\n",
        b"(12345678901234567890123\r\n",
        b"$0\r\n\r\n",
        b"$-1\r\n",
        b"$2\r\na\n\r\n",
        b"!3\r\nERR\r\n",
        b"=7\r\ntxt:abc\r\n",
        b"*-1\r\n",
        b"*0\r\n",
        b"%0\r\n",
        b"~0\r\n",
        b">1\r\n+x\r\n",
        b"%1\r\n+k\r\n*1\r\n:1\r\n",
    ];
    for frame in valid {
        assert!(
            frame::parse(frame).is_ok_and(|(_, used)| used == frame.len()),
            "{:?} should parse",
            String::from_utf8_lossy(frame)
        );
    }
    let deep = format!("{}:1\r\n", "*1\r\n".repeat(40));
    let invalid: &[&[u8]] = &[
        b":abc\r\n",
        b":\r\n",
        b":1.5\r\n",
        b":9223372036854775808\r\n",
        b":--1\r\n",
        b"_x\r\n",
        b",\r\n",
        b",1.\r\n",
        b",.5\r\n",
        b",1e\r\n",
        b",abc\r\n",
        b"#x\r\n",
        b"#\r\n",
        b"(1.5\r\n",
        b"(\r\n",
        b"\r\n",
        b"$-2\r\n",
        b"*-2\r\n",
        b"=-1\r\n",
        b"%-1\r\n",
        b"!-1\r\n",
        b"$05\r\nhello\r\n",
        b"$+5\r\nhello\r\n",
        b"$\r\n",
        b"*01\r\n:1\r\n",
        // Lengths whose payload end, or the CRLF after it, overflows usize.
        b"$18446744073709551615\r\n",
        b"$18446744073709551591\r\n",
        b"=3\r\nabc\r\n",
        b"=5\r\ntxt;x\r\n",
        b"$3\r\nabcd\r\n",
        b"+a\nb\r\n",
        b"+a\rb\r\n",
        b"+a\n",
        b"+a\rb",
        b"|1\r\n+k\r\n+v\r\n",
        b"?\r\n",
        deep.as_bytes(),
    ];
    for frame in invalid {
        assert!(
            matches!(frame::parse(frame), Err(frame::ParseError::Invalid(_))),
            "{:?} should be invalid, got {:?}",
            String::from_utf8_lossy(frame),
            frame::parse(frame)
        );
    }
    let incomplete: &[&[u8]] = &[
        b"",
        b"+OK",
        b"+OK\r",
        b"$5\r\nhel",
        b"$5\r\nhello",
        b"*2\r\n:1\r\n",
    ];
    for frame in incomplete {
        assert_eq!(
            frame::parse(frame),
            Err(frame::ParseError::Incomplete),
            "{:?}",
            String::from_utf8_lossy(frame)
        );
    }
}

fn diffs(valkey: &[u8], brr: &[u8]) -> Vec<Diff> {
    let mut out = Vec::new();
    frame::diff(
        &frame::parse_all(valkey).unwrap()[0],
        &frame::parse_all(brr).unwrap()[0],
        "",
        &mut out,
    );
    out
}

/// Map keys are compared by type and in order, repeated keys pair up by
/// occurrence, and values both sides send are compared even when the key
/// lists differ.
#[test]
fn comparator_compares_every_map_key_and_value() {
    let found = diffs(b"%1\r\n$5\r\nproto\r\n:3\r\n", b"%1\r\n+proto\r\n:3\r\n");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(
        (found[0].path.as_str(), found[0].kind),
        (".proto[key]", DiffKind::Type)
    );

    let found = diffs(
        b"%2\r\n+a\r\n:1\r\n+a\r\n:2\r\n",
        b"%2\r\n+a\r\n:1\r\n+a\r\n:3\r\n",
    );
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(
        (found[0].path.as_str(), found[0].kind),
        (".a", DiffKind::Value)
    );
    assert_eq!(found[0].brr, ":3");

    let found = diffs(b"%2\r\n+x\r\n:1\r\n+y\r\n:2\r\n", b"%1\r\n+y\r\n:3\r\n");
    let kinds: Vec<(&str, DiffKind)> = found.iter().map(|d| (d.path.as_str(), d.kind)).collect();
    assert_eq!(kinds, [("", DiffKind::Keys), (".y", DiffKind::Value)]);

    // A RESP2 flattened map reads the same way.
    let found = diffs(b"*2\r\n$2\r\nid\r\n:1\r\n", b"*2\r\n$2\r\nid\r\n:2\r\n");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].path, ".id");
}

/// A server's own values are masked only at the paths that report them,
/// and only when they are that server's values.
#[test]
fn masks_apply_only_at_their_paths_and_values() {
    let facts = |version: &str| ServerFacts {
        node_id: "n1".to_string(),
        ip: "10.0.0.1".to_string(),
        port: 7000,
        version: version.to_string(),
    };
    let masked = |facts: &ServerFacts, command: &str, reply: &[u8]| {
        let mut reply = frame::parse_all(reply).unwrap().remove(0);
        frame::mask(&mut reply, "", &facts.masks(command));
        reply.to_string()
    };
    let hello = |version: &str, id: &str| {
        format!(
            "%2\r\n$7\r\nversion\r\n${}\r\n{version}\r\n$2\r\nid\r\n:{id}\r\n",
            version.len()
        )
    };
    let placeholders = r#"%2[$"version", $"<version>", $"id", :<client-id>]"#;
    assert_eq!(
        masked(&facts("1.0"), "HELLO 3", hello("1.0", "7").as_bytes()),
        placeholders
    );
    // Another server's version, or a client ID that is not a positive
    // integer, stays as it is.
    assert_eq!(
        masked(&facts("1.0"), "HELLO 3", hello("1.1", "7").as_bytes()),
        r#"%2[$"version", $"1.1", $"id", :<client-id>]"#
    );
    for id in ["0", "-3"] {
        assert_eq!(
            masked(&facts("1.0"), "HELLO", hello("1.0", id).as_bytes()),
            format!(r#"%2[$"version", $"<version>", $"id", :{id}]"#)
        );
    }
    // Only HELLO's own fields: the same map under another command is untouched.
    assert_eq!(
        masked(
            &facts("1.0"),
            "CLUSTER SHARDS",
            hello("1.0", "7").as_bytes()
        ),
        r#"%2[$"version", $"1.0", $"id", :7]"#
    );

    let slots = b"*1\r\n*3\r\n:7000\r\n:7000\r\n*3\r\n$8\r\n10.0.0.1\r\n:7000\r\n$2\r\nn1\r\n";
    assert_eq!(
        masked(&facts("1.0"), "CLUSTER SLOTS", slots),
        r#"*1[*3[:7000, :7000, *3[$"<ip>", :<port>, $"<node-id>"]]]"#
    );
    let shards = |id: &str| {
        format!(
            "*1\r\n%1\r\n$5\r\nnodes\r\n*1\r\n%1\r\n$2\r\nid\r\n${}\r\n{id}\r\n",
            id.len()
        )
    };
    assert_eq!(
        masked(&facts("1.0"), "CLUSTER SHARDS", shards("n1").as_bytes()),
        r#"*1[%1[$"nodes", *1[%1[$"id", $"<node-id>"]]]]"#
    );
    assert_eq!(
        masked(&facts("1.0"), "CLUSTER SHARDS", shards("n2").as_bytes()),
        r#"*1[%1[$"nodes", *1[%1[$"id", $"n2"]]]]"#
    );
}

/// Every comparator check, each fed a brr reply that breaks it. brr's
/// current replies pass these checks, so the golden test alone would not
/// notice one of them being weakened.
#[test]
fn every_comparator_check_reports_its_difference() {
    let kinds = |found: &[Diff]| -> Vec<(String, DiffKind)> {
        found.iter().map(|d| (d.path.clone(), d.kind)).collect()
    };
    let info = |valkey: &str, brr: &str, sectioned: bool| {
        let mut out = Vec::new();
        compare_info(valkey, brr, sectioned, &mut out);
        kinds(&out)
    };
    let one = |path: &str, kind| vec![(path.to_string(), kind)];
    let server = "# Server\r\na:1\r\nb:x\r\n";
    assert_eq!(info(server, server, true), vec![]);
    for broken in [
        "# Server\r\na:1\r\nb:x\r\n\r\n",
        "# Server\r\na:1\r\nb:x",
        "# Server\r\na:1\nb:x\r\n",
        "# Server\r\na:1\rb:x\r\n",
        "# Server\r\na:1\r\nb\r\n",
        "Server\r\na:1\r\nb:x\r\n",
    ] {
        assert_eq!(
            info(server, broken, true),
            one("", DiffKind::Layout),
            "{broken:?}"
        );
    }
    assert_eq!(
        info(server, "# Server\r\nb:x\r\na:1\r\n", true),
        one("Server[order]", DiffKind::Keys)
    );
    assert_eq!(
        info(server, "# Server\r\na:y\r\nb:x\r\n", true),
        one("Server.a", DiffKind::Value)
    );
    // Only per-process fields are compared by shape; any other numeric
    // value must match exactly.
    let process = "# Server\r\nprocess_id:1\r\nport:6379\r\n";
    assert_eq!(
        info(process, "# Server\r\nprocess_id:2\r\nport:6379\r\n", true),
        vec![]
    );
    assert_eq!(
        info(process, "# Server\r\nprocess_id:x\r\nport:6379\r\n", true),
        one("Server.process_id", DiffKind::Value)
    );
    assert_eq!(
        info(process, "# Server\r\nprocess_id:1\r\nport:0\r\n", true),
        one("Server.port", DiffKind::Value)
    );
    assert_eq!(
        info(server, "# Server\r\na:1\r\nb:y\r\n", true),
        one("Server.b", DiffKind::Value)
    );
    assert_eq!(
        info(server, "# Server\r\nb:x\r\n", true),
        one("Server.a", DiffKind::Missing)
    );
    assert_eq!(
        info(server, "# Server\r\na:1\r\nb:x\r\nc:1\r\n", true),
        one("Server[extra]", DiffKind::Keys)
    );
    // Fields only brr sends are one difference per section, listed in brr's
    // order, so swapping two of them changes what an entry must match.
    let extra = |brr: &str| {
        let mut out = Vec::new();
        compare_info(server, brr, true, &mut out);
        out.into_iter().map(|diff| diff.brr).collect::<Vec<_>>()
    };
    assert_eq!(
        extra("# Server\r\na:1\r\nb:x\r\nc:1\r\nd:1\r\n"),
        [r#"["c", "d"]"#]
    );
    assert_eq!(
        extra("# Server\r\na:1\r\nb:x\r\nd:1\r\nc:1\r\n"),
        [r#"["d", "c"]"#]
    );
    assert_eq!(
        info(
            server,
            "# Server\r\na:1\r\nb:x\r\n\r\n# Mine\r\nm:1\r\n",
            true
        ),
        vec![
            ("".to_string(), DiffKind::Keys),
            ("Mine[extra]".to_string(), DiffKind::Keys)
        ]
    );
    assert_eq!(info("x:1\r\n", "x:2\r\n", false), one("x", DiffKind::Value));
    assert_eq!(
        info("x:1\r\n", "x:1\r\n\r\ny:1\r\n", false),
        one("", DiffKind::Layout)
    );

    let reply = |bytes: &[u8]| frame::parse_all(bytes).unwrap().remove(0);
    let scan = |valkey: &[u8], brr: &[u8]| {
        let mut out = Vec::new();
        compare_scan(&reply(valkey), &reply(brr), &mut out);
        kinds(&out)
    };
    let page = b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n";
    assert_eq!(
        scan(page, b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n"),
        vec![]
    );
    for broken in [
        &b"*2\r\n$1\r\n5\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n"[..],
        b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nc\r\n",
        b"*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n",
        b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n+b\r\n",
    ] {
        assert_eq!(
            scan(page, broken),
            one("", DiffKind::Value),
            "{:?}",
            String::from_utf8_lossy(broken)
        );
    }

    let facts = brr_facts();
    let nodes = |brr: &str| {
        let mut out = Vec::new();
        compare_cluster_nodes("a b c\nd e f\n", brr, &facts, &mut out);
        kinds(&out)
    };
    assert_eq!(nodes("a b c\nd e f\n"), vec![]);
    assert_eq!(
        nodes("a b c\r\nd e f\r\n"),
        one("line-endings", DiffKind::Layout)
    );
    assert_eq!(nodes("a b c\nd e f"), one("line-endings", DiffKind::Layout));
    assert_eq!(nodes("a b c\nd e f g\n"), one("line1", DiffKind::Length));
    assert_eq!(
        nodes("a b c\nd x f\n"),
        one("line1.column1", DiffKind::Value)
    );
    assert_eq!(nodes("a b c\n"), one("", DiffKind::Length));

    // A key only brr sends is listed with its value, so an entry that
    // excuses the extra key still pins what it holds.
    let valkey_map = b"%1\r\n$1\r\na\r\n:1\r\n";
    let extra_entry = |value: &[u8]| {
        let mut brr = b"%2\r\n$1\r\na\r\n:1\r\n$1\r\nz\r\n".to_vec();
        brr.extend_from_slice(value);
        diffs(valkey_map, &brr)
            .into_iter()
            .map(|diff| (diff.kind, diff.brr))
            .collect::<Vec<_>>()
    };
    let keys = r#"["a", "z"] with $"z" "#;
    assert_eq!(
        extra_entry(b"$2\r\naz\r\n"),
        [(DiffKind::Keys, format!("{keys}$\"az\""))]
    );
    assert_eq!(
        extra_entry(b"$2\r\nbz\r\n"),
        [(DiffKind::Keys, format!("{keys}$\"bz\""))]
    );
    assert_eq!(
        extra_entry(b"_\r\n"),
        [(DiffKind::Keys, format!("{keys}_"))]
    );

    let found = diffs(b"-ERR x\r\n", b"-WRONGTYPE x\r\n");
    assert_eq!(kinds(&found), one("", DiffKind::Code));
    let found = diffs(b"-ERR x\r\n", b"-ERR y\r\n");
    assert_eq!(kinds(&found), one("", DiffKind::Value));

    let mut valkey = vec![reply(b"+OK\r\n"), reply(b"+OK\r\n")];
    let mut brr = vec![reply(b"+OK\r\n")];
    let found = compare_script(&["PING", "PING"], &mut valkey, &mut brr, &brr_facts());
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!((found[0].0, found[0].1.kind), ("", DiffKind::Count));

    // A reply that already holds a placeholder would compare equal to a
    // masked value, as here, where Valkey's own address is masked to `<ip>`
    // and brr literally sends `<ip>`; on a frame or inside CLUSTER NODES text.
    let facts = brr_facts();
    let bulk = |text: &str| reply(format!("${}\r\n{text}\r\n", text.len()).as_bytes());
    // `[{nodes: [{endpoint: <endpoint>}]}]`, where the endpoint mask applies.
    let shards = |endpoint: &str| {
        reply(
            format!(
                "*1\r\n%1\r\n$5\r\nnodes\r\n*1\r\n%1\r\n$8\r\nendpoint\r\n${}\r\n{endpoint}\r\n",
                endpoint.len()
            )
            .as_bytes(),
        )
    };
    let mut valkey = vec![shards(&facts.ip)];
    let mut brr = vec![shards(IP)];
    let found = compare_script(&["CLUSTER SHARDS"], &mut valkey, &mut brr, &facts);
    assert_eq!(
        found
            .iter()
            .map(|(command, diff)| (*command, diff.kind))
            .collect::<Vec<_>>(),
        [("CLUSTER SHARDS", DiffKind::Placeholder)],
        "{found:?}"
    );
    let line = |id: &str| {
        format!(
            "{id} {}:{}@{} myself,master - 0 0 1 connected 0-16383\n",
            facts.ip,
            facts.port,
            facts.port + 10_000
        )
    };
    let mut valkey = vec![bulk(&line(&facts.node_id))];
    let mut brr = vec![bulk(&line(NODE_ID))];
    let found = compare_script(&["CLUSTER NODES"], &mut valkey, &mut brr, &facts);
    assert!(
        found.iter().any(
            |(command, diff)| *command == "CLUSTER NODES" && diff.kind == DiffKind::Placeholder
        ),
        "{found:?}"
    );
    // And no divergence can excuse one.
    let divergence = Divergence {
        versions: "*",
        command: "*",
        path: "*",
        kind: DiffKind::Placeholder,
        brr: "<ip>",
        why: "test",
    };
    assert!(!divergence.covers(&Found {
        version: "9.2.2".to_string(),
        script: "s",
        protocol: Protocol::Resp2,
        command: "CLUSTER SHARDS",
        diff: found[0].1.clone(),
    }));
}

/// Path globs stop at separators, and an `Exact` divergence stops covering
/// a difference once brr's value changes.
#[test]
fn divergence_patterns_match_only_what_they_name() {
    assert!(frame::glob_path("[*]", "[0]"));
    assert!(!frame::glob_path("[*]", "[0].nodes[1]"));
    assert!(frame::glob_path("[*].nodes[*].id", "[0].nodes[1].id"));
    assert!(!frame::glob_path("[*].nodes[*].id", "[0].nodes[1].id.x"));
    assert!(!frame::glob_path("Server.*", "Server[order]"));
    assert!(!frame::glob_path("Server.*", "Server.a.b"));
    assert!(frame::glob("HELLO*", "HELLO 3 4"));

    let divergence = Divergence {
        versions: "9.*",
        command: "PING*",
        path: "",
        kind: DiffKind::Value,
        brr: "+x",
        why: "test",
    };
    let found = |version: &str, brr: &str| Found {
        version: version.to_string(),
        script: "s",
        protocol: Protocol::Resp2,
        command: "PING a",
        diff: Diff {
            path: String::new(),
            kind: DiffKind::Value,
            valkey: "+y".to_string(),
            brr: brr.to_string(),
        },
    };
    assert!(divergence.covers(&found("9.2.2", "+x")));
    assert!(!divergence.covers(&found("9.2.2", "+x2")));
    assert!(!divergence.covers(&found("8.0.14", "+x")));
}

#[test]
fn cluster_nodes_masks_only_the_expected_values() {
    let facts = ServerFacts {
        node_id: "abc".to_string(),
        ip: "10.0.0.1".to_string(),
        port: 7000,
        version: "1.0.0".to_string(),
    };
    let line =
        |id: &str, addr: &str| format!("{id} {addr} myself,master - 0 0 3 connected 0-16383");
    for (id, addr, expected) in [
        (
            "abc",
            "10.0.0.1:7000@17000,host",
            line("<node-id>", "<ip>:<port>@<cport>,host"),
        ),
        ("abc", "10.0.0.1:7000", line("<node-id>", "<ip>:<port>")),
        (
            "stale",
            "10.0.0.1:7000@17000",
            line("stale", "<ip>:<port>@<cport>"),
        ),
        (
            "abc",
            "10.0.0.1:7001@17001",
            line("<node-id>", "10.0.0.1:7001@17001"),
        ),
        (
            "abc",
            "10.0.0.1:7000@17001",
            line("<node-id>", "<ip>:<port>@17001"),
        ),
        (
            "abc",
            "x10.0.0.1:7000@17000",
            line("<node-id>", "x10.0.0.1:7000@17000"),
        ),
    ] {
        assert_eq!(facts.mask_nodes_line(&line(id, addr)), expected);
    }
}

#[test]
fn multiset_difference_counts_repeats() {
    let found = ["a".to_string(), "b".to_string(), "b".to_string()];
    assert_eq!(
        multiset_difference(&["a", "b"], &found),
        (vec![], vec!["b"])
    );
    assert_eq!(
        multiset_difference(&["a", "b", "b", "c"], &found),
        (vec!["c"], vec![])
    );
    assert_eq!(
        multiset_difference(&["b"], &found),
        (vec![], vec!["a", "b"])
    );
}

/// The Valkey versions the record script pins (`valkey/valkey:<version>`
/// lines in its IMAGES list), which must be exactly the recorded ones.
fn pinned_versions() -> Vec<String> {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/record-valkey-golden.sh");
    let text = std::fs::read_to_string(&script)
        .unwrap_or_else(|err| panic!("{}: {err}", script.display()));
    let mut versions: Vec<String> = text
        .lines()
        .filter_map(|line| line.trim().strip_prefix("valkey/valkey:"))
        .map(str::to_string)
        .collect();
    versions.sort();
    versions
}

#[test]
fn replies_match_recorded_valkey() {
    let entries: Vec<PathBuf> = std::fs::read_dir(golden_root())
        .expect("testdata/valkey holds the recordings")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .collect();
    // A hidden directory is a recording being made, or one an interrupted
    // install moved aside (`.<version>.<pid>.previous`); either way the
    // recordings are not in a state to compare or bless.
    let hidden: Vec<&PathBuf> = entries
        .iter()
        .filter(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'))
        })
        .collect();
    assert!(
        hidden.is_empty(),
        "unfinished recording in {hidden:?}: finish or rerun the recording, or \
         restore a `.previous` directory to its version's name"
    );
    let mut versions = entries;
    versions.sort();
    let recorded: Vec<String> = versions
        .iter()
        .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        recorded,
        pinned_versions(),
        "the recorded versions must be exactly the images record-valkey-golden.sh pins"
    );

    let found = brr_testutil::uring::start(async move {
        let mut found = Vec::new();
        for dir in &versions {
            let version = dir.file_name().unwrap().to_string_lossy().into_owned();
            let valkey_facts = ServerFacts::read(dir);
            assert_recorded_inputs_current(dir);
            for script in SCRIPTS {
                let (state, _tmp) = golden_state(script.advertise).await;
                for &protocol in script.protocols() {
                    let commands = script.commands(protocol);
                    let path = golden_file(dir, script, protocol);
                    let recorded = std::fs::read(&path)
                        .unwrap_or_else(|err| panic!("{}: {err}; re-record", path.display()));
                    let mut valkey = frame::parse_all(&recorded)
                        .unwrap_or_else(|err| panic!("{}: {err}", path.display()));
                    let mut brr = frame::parse_all(&brr_replies(&state, &commands).await)
                        .unwrap_or_else(|err| panic!("brr reply to {}: {err}", script.name));
                    assert_eq!(
                        valkey.len(),
                        commands.len(),
                        "{} has {} replies for {} commands",
                        path.display(),
                        valkey.len(),
                        commands.len(),
                    );
                    for (command, diff) in
                        compare_script(&commands, &mut valkey, &mut brr, &valkey_facts)
                    {
                        found.push(Found {
                            version: version.clone(),
                            script: script.name,
                            protocol,
                            command,
                            diff,
                        });
                    }
                }
            }
        }
        found
    });

    let unexpected: Vec<&Found> = found
        .iter()
        .filter(|f| {
            SHARED_INFO_FIELDS.contains(&f.diff.path.as_str())
                || !DIVERGENCES.iter().any(|d| d.covers(f))
        })
        .collect();
    let stale: Vec<&Divergence> = DIVERGENCES
        .iter()
        .filter(|d| !found.iter().any(|f| d.covers(f)))
        .collect();
    let mut message = String::new();
    for f in &unexpected {
        message.push_str(&format!("{f}\n"));
    }
    for d in &stale {
        message.push_str(&format!(
            "listed divergence no longer occurs; remove it: {} `{}` {:?} at `{}` ({})\n",
            d.versions, d.command, d.kind, d.path, d.why
        ));
    }

    // A DIVERGENCES entry is a pattern, and one match anywhere keeps it alive.
    // Pin every occurrence it excuses, so a difference that goes away on one
    // version or protocol, or a new one a broad entry would hide, fails too.
    let mut excused: Vec<String> = found
        .iter()
        .filter(|f| !unexpected.iter().any(|u| std::ptr::eq(*u, *f)))
        .map(Found::occurrence)
        .collect();
    excused.sort();
    let pinned_path = golden_root().join("excused.txt");
    let mut occurrence_changes = 0;
    let bless = std::env::var("BRR_VALKEY_GOLDEN_BLESS").is_ok_and(|v| v == "1");
    if bless && !message.is_empty() {
        // Blessing records where listed differences occur; with unlisted or
        // stale ones, that list is not the one to keep.
        message.push_str("excused.txt was not rewritten: resolve the differences above first.\n");
    } else if bless {
        let mut text = String::from(EXCUSED_HEADER);
        for line in &excused {
            text.push_str(line);
            text.push('\n');
        }
        std::fs::write(&pinned_path, text).unwrap();
    } else {
        let text = std::fs::read_to_string(&pinned_path)
            .unwrap_or_else(|err| panic!("{}: {err}", pinned_path.display()));
        let mut pinned: Vec<&str> = text
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
            .collect();
        pinned.sort_unstable();
        let (gone, new) = multiset_difference(&pinned, &excused);
        for line in &gone {
            message.push_str(&format!(
                "excused difference no longer occurs: {}\n",
                line.replace('\t', " · ")
            ));
        }
        for line in &new {
            message.push_str(&format!(
                "new difference excused only by a broad DIVERGENCES entry: {}\n",
                line.replace('\t', " · ")
            ));
        }
        occurrence_changes = gone.len() + new.len();
        if occurrence_changes > 0 {
            message.push_str(
                "If intended, rerun with BRR_VALKEY_GOLDEN_BLESS=1 to rewrite \
                 testdata/valkey/excused.txt, and review its diff.\n",
            );
        }
    }
    assert!(
        message.is_empty(),
        "brr's replies differ from recorded Valkey ({} unlisted, {} stale, \
         {occurrence_changes} excused occurrences changed):\n{message}",
        unexpected.len(),
        stale.len(),
    );
}

const EXCUSED_HEADER: &str = "\
# Every difference DIVERGENCES excuses, one per line:
# version, script, protocol, command, kind, path (tab-separated).
# Written by BRR_VALKEY_GOLDEN_BLESS=1; review changes like code.
";

/// The lines of `pinned` missing from `found`, and of `found` missing from
/// `pinned`, counting repeats (a script may send a command twice). Both
/// inputs are sorted.
fn multiset_difference<'a>(
    pinned: &[&'a str],
    found: &'a [String],
) -> (Vec<&'a str>, Vec<&'a str>) {
    let (mut gone, mut new) = (Vec::new(), Vec::new());
    let (mut i, mut j) = (0, 0);
    while i < pinned.len() || j < found.len() {
        match (pinned.get(i), found.get(j)) {
            (Some(p), Some(f)) if *p == f.as_str() => {
                i += 1;
                j += 1;
            }
            (Some(p), Some(f)) if *p < f.as_str() => {
                gone.push(*p);
                i += 1;
            }
            (Some(p), None) => {
                gone.push(*p);
                i += 1;
            }
            (_, Some(f)) => {
                new.push(f.as_str());
                j += 1;
            }
            (None, None) => unreachable!(),
        }
    }
    (gone, new)
}

/// How long the recorder waits to connect to Valkey, and for each read or
/// write, before it gives up: a stalled server fails the recording instead
/// of hanging it (and the recording script's container cleanup with it).
const RECORDER_TIMEOUT: Duration = Duration::from_secs(10);

/// Send `commands` to the Valkey at `addr` on a new connection and return
/// its raw replies. Every connection the recorder makes goes through here:
/// before anything else is sent on it, it reads `INFO server` and checks that
/// the run ID is `run_id`, the ID of the server the recording script started,
/// so no command (`FLUSHALL` above all) can reach another server, even one
/// that has since taken over the address. `phase` names the step in failures.
fn valkey_request(addr: &str, run_id: &str, phase: &str, commands: &[Vec<&str>]) -> Vec<u8> {
    let fail = |what: &str, err: &dyn std::fmt::Display| -> ! {
        panic!("recording {phase}: {what} {addr}: {err}")
    };
    let socket: std::net::SocketAddr = addr.parse().unwrap_or_else(|err| fail("bad address", &err));
    let mut stream = std::net::TcpStream::connect_timeout(&socket, RECORDER_TIMEOUT)
        .unwrap_or_else(|err| fail("connecting to", &err));
    stream
        .set_read_timeout(Some(RECORDER_TIMEOUT))
        .and_then(|()| stream.set_write_timeout(Some(RECORDER_TIMEOUT)))
        .unwrap_or_else(|err| fail("setting timeouts for", &err));

    stream
        .write_all(&encode_commands(&["INFO server"]))
        .unwrap_or_else(|err| fail("sending INFO to", &err));
    let mut buf = Vec::new();
    let info = loop {
        match frame::parse(&buf) {
            Ok((reply, used)) if used == buf.len() => break reply,
            Ok(_) => fail("more than one reply to INFO from", &"extra bytes"),
            Err(frame::ParseError::Invalid(why)) => fail("invalid INFO reply from", &why),
            Err(frame::ParseError::Incomplete) => {}
        }
        let mut chunk = [0u8; 4096];
        match stream.read(&mut chunk) {
            Ok(0) => fail("connection closed before INFO by", &"EOF"),
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(err) => fail("reading INFO from", &err),
        }
    };
    let found = info
        .text_payload()
        .and_then(|text| text.lines().find_map(|line| line.strip_prefix("run_id:")))
        .map(str::trim);
    assert_eq!(
        found,
        Some(run_id),
        "recording {phase}: {addr} is not the Valkey the recording script started"
    );

    stream
        .write_all(&encode_argvs(commands))
        .and_then(|()| stream.shutdown(std::net::Shutdown::Write))
        .unwrap_or_else(|err| fail("sending to", &err));
    let mut data = Vec::new();
    stream
        .read_to_end(&mut data)
        .unwrap_or_else(|err| fail("reading replies from", &err));
    let replies = frame::parse_all(&data).unwrap_or_else(|err| fail("invalid replies from", &err));
    assert_eq!(
        replies.len(),
        commands.len(),
        "recording {phase}: {commands:?}: {replies:?}"
    );
    data
}

/// Record Valkey's replies to [`SCRIPTS`]. Run through
/// `scripts/record-valkey-golden.sh`, which starts each Valkey version as a
/// single-node cluster owning every slot and passes that container's own
/// address in `BRR_VALKEY_GOLDEN_ADDR` and its run ID in
/// `BRR_VALKEY_GOLDEN_RUN_ID`, which every connection checks
/// ([`valkey_request`]).
#[test]
#[ignore = "needs a running Valkey; run scripts/record-valkey-golden.sh"]
fn record_valkey_golden() {
    let addr = std::env::var("BRR_VALKEY_GOLDEN_ADDR").expect("BRR_VALKEY_GOLDEN_ADDR=host:port");
    let (ip, port) = addr.rsplit_once(':').unwrap();
    let run_id = std::env::var("BRR_VALKEY_GOLDEN_RUN_ID")
        .expect("BRR_VALKEY_GOLDEN_RUN_ID: run scripts/record-valkey-golden.sh");
    let request =
        |phase: &str, commands: &[Vec<&str>]| valkey_request(&addr, &run_id, phase, commands);
    let words = |commands: &[&'static str]| -> Vec<Vec<&'static str>> {
        commands
            .iter()
            .map(|command| command.split_whitespace().collect())
            .collect()
    };
    let text = |phase: &str, commands: &[&'static str]| -> String {
        let reply = frame::parse_all(&request(phase, &words(commands)))
            .unwrap()
            .pop()
            .unwrap();
        reply
            .text_payload()
            .unwrap_or_else(|| panic!("recording {phase}: expected text, got {reply}"))
            .to_string()
    };

    let info = text("server facts", &["INFO server"]);
    let version = info
        .lines()
        .find_map(|line| line.strip_prefix("valkey_version:"))
        .expect("valkey_version in INFO server")
        .trim()
        .to_string();
    // The version names a directory the recorder replaces, so it must be a
    // plain release number.
    assert!(
        version.split('.').count() == 3
            && version
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())),
        "unexpected valkey_version {version:?}"
    );
    let node_id = text("server facts", &["CLUSTER MYID"]);
    // Record into a staging directory and move it into place only once every
    // script is recorded, so a failed run never leaves new replies next to
    // another run's server facts. The golden test skips hidden directories.
    let final_dir = golden_root().join(&version);
    // The process ID keeps concurrent recordings of one version apart.
    let dir = golden_root().join(format!(".{version}.{}.recording", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // Removes the staging directory if the recording fails; after the move
    // into place there is nothing left to remove.
    struct Staging(PathBuf);
    impl Drop for Staging {
        fn drop(&mut self) {
            if self.0.exists() {
                if let Err(err) = std::fs::remove_dir_all(&self.0) {
                    eprintln!("could not remove {}: {err}", self.0.display());
                }
            }
        }
    }
    let staging = Staging(dir.clone());
    std::fs::write(
        dir.join("server.txt"),
        format!("node_id={node_id}\nip={ip}\nport={port}\nversion={version}\n"),
    )
    .unwrap();

    let dataset = dataset_text();
    std::fs::write(dir.join("dataset.txt"), &dataset).unwrap();
    // Argument lists, not command strings, so an empty value stays an
    // argument.
    let load: Vec<Vec<&str>> = std::iter::once(vec!["FLUSHALL"])
        .chain(dataset.lines().map(|entry| {
            let (key, value) = entry.split_once(' ').expect("`key value` line");
            vec!["SET", key, value]
        }))
        .collect();
    let set_up = |phase: &str, commands: &[Vec<&str>]| {
        let replies = frame::parse_all(&request(phase, commands)).unwrap();
        for (command, reply) in commands.iter().zip(&replies) {
            assert_eq!(
                reply,
                &frame::Frame::Line(b'+', b"OK".to_vec()),
                "{phase} setup failed at {command:?}: {reply}"
            );
        }
    };
    for script in SCRIPTS {
        for &protocol in script.protocols() {
            set_up("dataset", &load);
            set_up("endpoint", &script.advertise.valkey_setup());
            let data = request(
                &format!("{} {}", script.name, protocol.name()),
                &words(&script.commands(protocol)),
            );
            std::fs::write(golden_file(&dir, script, protocol), data).unwrap();
            std::fs::write(
                commands_file(&dir, script, protocol),
                commands_text(script, protocol),
            )
            .unwrap();
        }
    }
    // Keep the previous recording until the new one is in place, and put it
    // back if the move fails. If two recorders of one version finish
    // together, the last to install wins (or, if both move at once, one
    // fails); either way the installed directory is one complete recording.
    let previous = golden_root().join(format!(".{version}.{}.previous", std::process::id()));
    if final_dir.exists() {
        std::fs::rename(&final_dir, &previous).unwrap();
    }
    if let Err(err) = std::fs::rename(&dir, &final_dir) {
        if previous.exists() {
            std::fs::rename(&previous, &final_dir).unwrap();
        }
        panic!("could not move {} into place: {err}", dir.display());
    }
    drop(staging);
    if previous.exists() {
        std::fs::remove_dir_all(&previous).unwrap();
    }
    eprintln!("recorded Valkey {version} into {}", final_dir.display());
}
