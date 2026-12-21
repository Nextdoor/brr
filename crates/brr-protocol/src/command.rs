//! Command definitions and parsing.

use crate::RespValue;

/// Valkey commands supported by BRR.
///
/// All fields borrow from the input buffer — no per-command allocation
/// for key data.
#[derive(Debug, Clone, PartialEq)]
pub enum Command<'a> {
    // Data commands
    Get {
        key: &'a [u8],
    },
    MGet {
        keys: Vec<&'a [u8]>,
    },
    Exists {
        keys: Vec<&'a [u8]>,
    },
    Scan {
        cursor: &'a [u8],
        match_pattern: Option<&'a [u8]>,
        count: Option<u64>,
    },

    // Connection commands
    Ping {
        message: Option<&'a [u8]>,
    },
    Echo {
        message: &'a [u8],
    },

    // Cluster commands
    ClusterSlots,
    ClusterShards,
    ClusterNodes,
    ClusterInfo,
    ClusterKeyslot {
        key: &'a [u8],
    },

    // BRR custom commands
    BrrStatus,

    // Connection management
    Hello {
        /// Requested protocol version (2 or 3). None means keep current.
        version: Option<u32>,
    },

    // Admin commands
    Readonly,
    Readwrite,
    Asking,
    Info {
        section: Option<&'a str>,
    },
    Command,
    CommandDocs {
        commands: Vec<&'a str>,
    },
}

/// Error when parsing a command.
#[derive(Debug, Clone)]
pub struct CommandError {
    /// The error code the reply starts with: `ERR` for most errors, or a
    /// specific code such as `NOPROTO` that clients match on.
    pub code: &'static str,
    pub message: String,
}

impl CommandError {
    /// An `ERR` error.
    pub fn new(msg: impl Into<String>) -> Self {
        Self::with_code("ERR", msg)
    }

    /// An error with a specific code in place of `ERR`.
    pub fn with_code(code: &'static str, msg: impl Into<String>) -> Self {
        Self {
            code,
            message: msg.into(),
        }
    }

    /// The error reply's text, `<code> <message>`, as sent after the `-`.
    pub fn reply_text(&self) -> String {
        format!("{} {}", self.code, self.message)
    }
}

impl<'a> Command<'a> {
    /// Parses a command from a RESP value (expected to be an array).
    pub fn parse(value: &'a RespValue) -> Result<Self, CommandError> {
        let args = match value {
            RespValue::Array(Some(args)) if !args.is_empty() => args,
            _ => return Err(CommandError::new("expected non-empty array")),
        };

        // Extract raw bytes from each RESP element.
        let bytes: Result<Vec<&'a [u8]>, _> = args.iter().map(Self::get_bytes_ref).collect();
        Self::from_args(&bytes?)
    }

    /// Build a command from raw byte-slice arguments.
    ///
    /// Shared dispatch logic used by both `parse` (from `RespValue`) and
    /// the zero-copy RESP parser (from raw buffer).
    pub fn from_args(args: &[&'a [u8]]) -> Result<Self, CommandError> {
        if args.is_empty() {
            return Err(CommandError::new("expected non-empty array"));
        }

        let cmd_bytes = args[0];

        match cmd_bytes {
            c if c.eq_ignore_ascii_case(b"GET") => {
                if args.len() != 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'GET' command",
                    ));
                }
                Ok(Command::Get { key: args[1] })
            }
            c if c.eq_ignore_ascii_case(b"MGET") => {
                if args.len() < 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'MGET' command",
                    ));
                }
                Ok(Command::MGet {
                    keys: args[1..].to_vec(),
                })
            }
            c if c.eq_ignore_ascii_case(b"EXISTS") => {
                if args.len() < 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'EXISTS' command",
                    ));
                }
                Ok(Command::Exists {
                    keys: args[1..].to_vec(),
                })
            }
            c if c.eq_ignore_ascii_case(b"SCAN") => {
                if args.len() < 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'SCAN' command",
                    ));
                }
                let cursor = args[1];

                let mut match_pattern: Option<&'a [u8]> = None;
                let mut count: Option<u64> = None;
                let mut i = 2;
                while i < args.len() {
                    let keyword = args[i];
                    if keyword.eq_ignore_ascii_case(b"MATCH") {
                        if i + 1 >= args.len() {
                            return Err(CommandError::new(
                                "syntax error: MATCH requires a pattern argument",
                            ));
                        }
                        match_pattern = Some(args[i + 1]);
                        i += 2;
                    } else if keyword.eq_ignore_ascii_case(b"COUNT") {
                        if i + 1 >= args.len() {
                            return Err(CommandError::new(
                                "syntax error: COUNT requires a numeric argument",
                            ));
                        }
                        let count_str = std::str::from_utf8(args[i + 1])
                            .map_err(|_| CommandError::new("invalid UTF-8"))?;
                        count = Some(count_str.parse::<u64>().map_err(|_| {
                            CommandError::new("value is not an integer or out of range")
                        })?);
                        i += 2;
                    } else {
                        return Err(CommandError::new(format!(
                            "syntax error: unexpected argument '{}'",
                            String::from_utf8_lossy(keyword)
                        )));
                    }
                }

                Ok(Command::Scan {
                    cursor,
                    match_pattern,
                    count,
                })
            }
            c if c.eq_ignore_ascii_case(b"PING") => {
                let message = if args.len() > 1 { Some(args[1]) } else { None };
                Ok(Command::Ping { message })
            }
            c if c.eq_ignore_ascii_case(b"ECHO") => {
                if args.len() != 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'ECHO' command",
                    ));
                }
                Ok(Command::Echo { message: args[1] })
            }
            c if c.eq_ignore_ascii_case(b"CLUSTER") => {
                if args.len() < 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'CLUSTER' command",
                    ));
                }
                let sub_bytes = args[1];
                match sub_bytes {
                    s if s.eq_ignore_ascii_case(b"SLOTS") => Ok(Command::ClusterSlots),
                    s if s.eq_ignore_ascii_case(b"SHARDS") => Ok(Command::ClusterShards),
                    s if s.eq_ignore_ascii_case(b"NODES") => Ok(Command::ClusterNodes),
                    s if s.eq_ignore_ascii_case(b"INFO") => Ok(Command::ClusterInfo),
                    s if s.eq_ignore_ascii_case(b"KEYSLOT") => {
                        if args.len() != 3 {
                            return Err(CommandError::new(
                                "wrong number of arguments for 'CLUSTER KEYSLOT' command",
                            ));
                        }
                        Ok(Command::ClusterKeyslot { key: args[2] })
                    }
                    _ => {
                        let subcommand = String::from_utf8_lossy(sub_bytes).to_uppercase();
                        Err(CommandError::new(format!(
                            "unknown CLUSTER subcommand '{subcommand}'"
                        )))
                    }
                }
            }
            c if c.eq_ignore_ascii_case(b"BRR") => {
                if args.len() < 2 {
                    return Err(CommandError::new(
                        "wrong number of arguments for 'BRR' command",
                    ));
                }
                let sub_bytes = args[1];
                match sub_bytes {
                    s if s.eq_ignore_ascii_case(b"STATUS") => Ok(Command::BrrStatus),
                    _ => {
                        let subcommand = String::from_utf8_lossy(sub_bytes).to_uppercase();
                        Err(CommandError::new(format!(
                            "unknown BRR subcommand '{subcommand}'"
                        )))
                    }
                }
            }
            c if c.eq_ignore_ascii_case(b"READONLY") => Ok(Command::Readonly),
            c if c.eq_ignore_ascii_case(b"READWRITE") => Ok(Command::Readwrite),
            c if c.eq_ignore_ascii_case(b"ASKING") => Ok(Command::Asking),
            c if c.eq_ignore_ascii_case(b"INFO") => {
                let section = if args.len() > 1 {
                    Some(
                        std::str::from_utf8(args[1])
                            .map_err(|_| CommandError::new("invalid UTF-8"))?,
                    )
                } else {
                    None
                };
                Ok(Command::Info { section })
            }
            c if c.eq_ignore_ascii_case(b"HELLO") => {
                let version = if args.len() > 1 {
                    let v_str = std::str::from_utf8(args[1])
                        .map_err(|_| CommandError::new("invalid UTF-8"))?;
                    // Valkey reads the version as a signed 64-bit integer, so
                    // `HELLO 0` or `HELLO -1` is an unsupported version rather
                    // than a non-integer. Its `string2ll` takes only the
                    // canonical form, so `+3` and `03` are not integers.
                    let v: i64 = v_str
                        .parse()
                        .ok()
                        .filter(|v: &i64| v.to_string() == v_str)
                        .ok_or_else(|| {
                            CommandError::new("Protocol version is not an integer or out of range")
                        })?;
                    match v {
                        2 => Some(2),
                        3 => Some(3),
                        _ => {
                            return Err(CommandError::with_code(
                                "NOPROTO",
                                "unsupported protocol version",
                            ))
                        }
                    }
                } else {
                    None
                };
                Ok(Command::Hello { version })
            }
            c if c.eq_ignore_ascii_case(b"COMMAND") => {
                if args.len() > 1 && args[1].eq_ignore_ascii_case(b"DOCS") {
                    let commands: Result<Vec<&'a str>, _> = args[2..]
                        .iter()
                        .map(|b| {
                            std::str::from_utf8(b).map_err(|_| CommandError::new("invalid UTF-8"))
                        })
                        .collect();
                    return Ok(Command::CommandDocs {
                        commands: commands?,
                    });
                }
                Ok(Command::Command)
            }
            _ => {
                let cmd_name = String::from_utf8_lossy(cmd_bytes).to_uppercase();
                Err(CommandError::new(format!("unknown command '{cmd_name}'")))
            }
        }
    }

    /// Borrows the raw bytes from a RESP value without copying.
    fn get_bytes_ref(value: &RespValue) -> Result<&[u8], CommandError> {
        match value {
            RespValue::BulkString(Some(data)) => Ok(data),
            RespValue::SimpleString(s) => Ok(s.as_bytes()),
            _ => Err(CommandError::new("expected bulk string")),
        }
    }
}

#[cfg(test)]
mod tests;
