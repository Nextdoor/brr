//! RESP protocol parsing and command handling for BRR.
//!
//! This crate provides:
//! - RESP2/RESP3 protocol parser and serializer
//! - Command definitions and dispatcher
//! - Response formatting
//! - Valkey cluster hash slot computation

pub mod command;
pub mod fast;
pub mod hash;
pub mod parser;
pub mod resp;

pub use command::{Command, CommandError};
pub use fast::parse_command;
pub use hash::{compute_slot, extract_hash_tag, HASH_SLOT_COUNT};
pub use parser::{parse_commands, parse_commands_limited, Parser};
pub use resp::{ProtocolVersion, RespValue, VectoredBuf};
