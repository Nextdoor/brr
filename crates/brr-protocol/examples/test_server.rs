//! Simple test server for redis-cli compatibility testing.
//!
//! This server accepts redis-cli connections and responds to basic commands.
//! It's useful for manual testing and validation of protocol compatibility.
//!
//! Usage:
//!   cargo run --example test_server
//!   redis-cli -p 16379 PING

use brr_protocol::{parse_commands, Command, RespValue};
use bytes::BytesMut;
use std::collections::HashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Parse port from command line args or use default
    let port = std::env::args()
        .nth(1)
        .and_then(|p| p.parse().ok())
        .unwrap_or(16379);

    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
    println!("Test server listening on 127.0.0.1:{}", port);
    println!("Connect with: redis-cli -p {}", port);
    println!();

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("New connection from {}", addr);

        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket).await {
                eprintln!("Connection error: {}", e);
            }
            println!("Connection closed: {}", addr);
        });
    }
}

async fn handle_connection(mut socket: TcpStream) -> anyhow::Result<()> {
    // Simple in-memory storage for this test server
    let mut storage: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();

    // Pre-populate some test data
    storage.insert(b"foo".to_vec(), b"bar".to_vec());
    storage.insert(b"hello".to_vec(), b"world".to_vec());
    storage.insert(b"test:key".to_vec(), b"test:value".to_vec());

    let mut buf = BytesMut::with_capacity(4096);
    let mut response_buf = BytesMut::with_capacity(4096);

    loop {
        // Read data from socket
        let n = socket.read_buf(&mut buf).await?;
        if n == 0 {
            // Connection closed
            return Ok(());
        }

        // Parse commands
        let commands = parse_commands(&mut buf);

        // Execute each command and generate response
        for resp_value in commands {
            let response = match Command::parse(&resp_value) {
                Ok(cmd) => execute_command(&storage, cmd),
                Err(e) => RespValue::error(format!("ERR {}", e.message)),
            };

            // Serialize response
            response.serialize_flat(&mut response_buf);
        }

        // Send responses
        if !response_buf.is_empty() {
            socket.write_all(&response_buf).await?;
            response_buf.clear();
        }
    }
}

fn execute_command(storage: &HashMap<Vec<u8>, Vec<u8>>, cmd: Command) -> RespValue {
    match cmd {
        Command::Ping { message } => match message {
            Some(msg) => RespValue::bulk(msg.to_vec()),
            None => RespValue::pong(),
        },

        Command::Echo { message } => RespValue::bulk(message.to_vec()),

        Command::Get { key } => storage
            .get(key)
            .map_or_else(RespValue::null, |v| RespValue::bulk(v.clone())),

        Command::MGet { keys } => {
            let values: Vec<RespValue> = keys
                .iter()
                .map(|key| {
                    storage
                        .get(*key)
                        .map_or_else(RespValue::null, |v| RespValue::bulk(v.clone()))
                })
                .collect();
            RespValue::array(values)
        }

        Command::Exists { keys } => {
            let count = keys.iter().filter(|k| storage.contains_key(&k[..])).count();
            RespValue::Integer(count as i64)
        }

        Command::ClusterSlots => {
            // Return a simple single-node cluster
            RespValue::array(vec![RespValue::array(vec![
                RespValue::Integer(0),
                RespValue::Integer(16383),
                RespValue::array(vec![
                    RespValue::bulk(b"127.0.0.1".to_vec()),
                    RespValue::Integer(16379),
                    RespValue::bulk(b"test-node-0".to_vec()),
                ]),
            ])])
        }

        Command::ClusterShards => RespValue::array(vec![RespValue::array(vec![
            RespValue::bulk(b"slots".to_vec()),
            RespValue::array(vec![RespValue::Integer(0), RespValue::Integer(16383)]),
            RespValue::bulk(b"nodes".to_vec()),
            RespValue::array(vec![RespValue::array(vec![
                RespValue::bulk(b"id".to_vec()),
                RespValue::bulk(b"test-node-0".to_vec()),
                RespValue::bulk(b"endpoint".to_vec()),
                RespValue::bulk(b"127.0.0.1".to_vec()),
                RespValue::bulk(b"ip".to_vec()),
                RespValue::bulk(b"127.0.0.1".to_vec()),
                RespValue::bulk(b"port".to_vec()),
                RespValue::Integer(16379),
                RespValue::bulk(b"role".to_vec()),
                RespValue::bulk(b"master".to_vec()),
                RespValue::bulk(b"replication-offset".to_vec()),
                RespValue::Integer(0),
                RespValue::bulk(b"health".to_vec()),
                RespValue::bulk(b"online".to_vec()),
            ])]),
        ])]),

        Command::ClusterNodes => {
            let nodes = "test-node-0 127.0.0.1:16379 master - 0 0 1 connected 0-16383\n";
            RespValue::bulk(nodes.as_bytes().to_vec())
        }

        Command::ClusterInfo => {
            let info = "cluster_state:ok\n\
                       cluster_slots_assigned:16384\n\
                       cluster_slots_ok:16384\n\
                       cluster_slots_pfail:0\n\
                       cluster_slots_fail:0\n\
                       cluster_known_nodes:1\n\
                       cluster_size:1\n";
            RespValue::bulk(info.as_bytes().to_vec())
        }

        Command::ClusterKeyslot { key } => {
            use brr_protocol::compute_slot;
            RespValue::Integer(compute_slot(key) as i64)
        }

        Command::Info { section: _ } => {
            let info = "# Server\n\
                       redis_version:7.0.0-brr-test\n\
                       redis_mode:standalone\n\
                       os:Linux\n\
                       # Clients\n\
                       connected_clients:1\n\
                       # Memory\n\
                       used_memory:1024\n\
                       # Stats\n\
                       total_connections_received:1\n\
                       total_commands_processed:1\n";
            RespValue::bulk(info.as_bytes().to_vec())
        }

        Command::Command => {
            // Return a simple array with command names for testing
            let commands = vec![
                RespValue::bulk(b"get".to_vec()),
                RespValue::bulk(b"mget".to_vec()),
                RespValue::bulk(b"exists".to_vec()),
                RespValue::bulk(b"ping".to_vec()),
                RespValue::bulk(b"echo".to_vec()),
            ];
            RespValue::array(commands)
        }
        Command::CommandDocs { commands: _ } => RespValue::array(vec![]),
        Command::BrrStatus => RespValue::bulk(b"{}".to_vec()),
        Command::Readonly => RespValue::ok(),
        Command::Readwrite => RespValue::ok(),
        Command::Asking => RespValue::ok(),
        Command::Scan { .. } => RespValue::array(vec![
            RespValue::bulk(b"0".to_vec()),
            RespValue::array(vec![]),
        ]),
        Command::Hello { version } => {
            let proto = version.unwrap_or(2);
            RespValue::array(vec![
                RespValue::bulk(b"server".to_vec()),
                RespValue::bulk(b"brr".to_vec()),
                RespValue::bulk(b"proto".to_vec()),
                RespValue::Integer(i64::from(proto)),
            ])
        }
    }
}
