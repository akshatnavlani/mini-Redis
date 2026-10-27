// Command validation and dispatch.
//
// `parse_command` turns a borrowed RESP frame into an owned, typed `Command`
// (copying only the bytes it keeps). `dispatch` runs a command against the
// store and builds the reply. Errors use the same wording as Redis so that
// clients and tests can match on them.
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::resp::{Frame, Response};
use crate::store::{self, ExpireOutcome, StoreHandle};

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Ping {
        message: Option<Bytes>,
    },
    Get {
        key: Bytes,
    },
    Set {
        key: Bytes,
        value: Bytes,
        expiration: Option<Duration>,
    },
    Del {
        keys: Vec<Bytes>,
    },
    Exists {
        keys: Vec<Bytes>,
    },
    Expire {
        key: Bytes,
        seconds: i64,
    },
    Ttl {
        key: Bytes,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum CommandError {
    /// The request was not an array of bulk strings.
    InvalidRequest,
    /// `*0\r\n` - Redis silently ignores it; we answer with an error so the
    /// client never waits for a reply that will not come.
    EmptyCommand,
    UnknownCommand(String),
    WrongArgumentCount(&'static str),
    SyntaxError,
    NotAnInteger,
    InvalidExpireTime(&'static str),
}

impl CommandError {
    pub fn to_response(&self) -> Response {
        let message = match self {
            CommandError::InvalidRequest => {
                "ERR Protocol error: expected an array of bulk strings".to_string()
            }
            CommandError::EmptyCommand => "ERR empty command".to_string(),
            CommandError::UnknownCommand(name) => format!("ERR unknown command '{name}'"),
            CommandError::WrongArgumentCount(name) => {
                format!("ERR wrong number of arguments for '{name}' command")
            }
            CommandError::SyntaxError => "ERR syntax error".to_string(),
            CommandError::NotAnInteger => "ERR value is not an integer or out of range".to_string(),
            CommandError::InvalidExpireTime(name) => {
                format!("ERR invalid expire time in '{name}' command")
            }
        };
        Response::Error(Bytes::from(message))
    }
}

// Function reference: COMMANDS-001
// Function name: parse_command
// Input: a parsed RESP array of bulk-string arguments.
// Output: a typed command or command-specific error.
// Description: Validate command name, arity, options, and numeric arguments.
// Why it exists: Keep wire parsing separate from command grammar and semantics.
pub fn parse_command(frame: Frame<'_>) -> Result<Command, CommandError> {
    let Frame::Array(elements) = frame else {
        return Err(CommandError::InvalidRequest);
    };
    // Borrow the argument slices first; copy only what the command keeps.
    let arguments: Vec<&[u8]> = elements
        .into_iter()
        .map(|element| match element {
            Frame::BulkString(Some(value)) => Ok(value),
            _ => Err(CommandError::InvalidRequest),
        })
        .collect::<Result<_, _>>()?;
    let Some((name, rest)) = arguments.split_first() else {
        return Err(CommandError::EmptyCommand);
    };
    let owned = |bytes: &[u8]| Bytes::copy_from_slice(bytes);
    let arity = |name: &'static str, ok: bool| {
        if ok {
            Ok(())
        } else {
            Err(CommandError::WrongArgumentCount(name))
        }
    };

    if name.eq_ignore_ascii_case(b"PING") {
        arity("ping", rest.len() <= 1)?;
        return Ok(Command::Ping {
            message: rest.first().map(|m| owned(m)),
        });
    }
    if name.eq_ignore_ascii_case(b"GET") {
        arity("get", rest.len() == 1)?;
        return Ok(Command::Get {
            key: owned(rest[0]),
        });
    }
    if name.eq_ignore_ascii_case(b"SET") {
        arity("set", rest.len() >= 2)?;
        let expiration = parse_set_options(&rest[2..])?;
        return Ok(Command::Set {
            key: owned(rest[0]),
            value: owned(rest[1]),
            expiration,
        });
    }
    if name.eq_ignore_ascii_case(b"DEL") {
        arity("del", !rest.is_empty())?;
        return Ok(Command::Del {
            keys: rest.iter().map(|k| owned(k)).collect(),
        });
    }
    if name.eq_ignore_ascii_case(b"EXISTS") {
        arity("exists", !rest.is_empty())?;
        return Ok(Command::Exists {
            keys: rest.iter().map(|k| owned(k)).collect(),
        });
    }
    if name.eq_ignore_ascii_case(b"EXPIRE") {
        arity("expire", rest.len() == 2)?;
        return Ok(Command::Expire {
            key: owned(rest[0]),
            seconds: parse_integer(rest[1])?,
        });
    }
    if name.eq_ignore_ascii_case(b"TTL") {
        arity("ttl", rest.len() == 1)?;
        return Ok(Command::Ttl {
            key: owned(rest[0]),
        });
    }
    Err(CommandError::UnknownCommand(
        String::from_utf8_lossy(name).into_owned(),
    ))
}

// Function reference: COMMANDS-003
// Function name: parse_set_options
// Input: the tokens after `SET key value`.
// Output: optional TTL, or a syntax / invalid-expire error.
// Description: Supports `EX seconds` and `PX milliseconds` (case-insensitive).
// Both, a repeated option, or an unknown token is a syntax error, and a TTL
// that is not a positive integer is rejected as in Redis.
fn parse_set_options(options: &[&[u8]]) -> Result<Option<Duration>, CommandError> {
    let mut expiration = None;
    let mut index = 0;
    while index < options.len() {
        let option = options[index];
        let is_ex = option.eq_ignore_ascii_case(b"EX");
        let is_px = option.eq_ignore_ascii_case(b"PX");
        if !(is_ex || is_px) || expiration.is_some() {
            return Err(CommandError::SyntaxError);
        }
        let Some(amount) = options.get(index + 1) else {
            return Err(CommandError::SyntaxError);
        };
        let amount = parse_integer(amount)?;
        if amount <= 0 {
            return Err(CommandError::InvalidExpireTime("set"));
        }
        let amount = amount as u64;
        expiration = Some(if is_ex {
            Duration::from_secs(amount)
        } else {
            Duration::from_millis(amount)
        });
        index += 2;
    }
    Ok(expiration)
}

fn parse_integer(value: &[u8]) -> Result<i64, CommandError> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|text| text.parse::<i64>().ok())
        .ok_or(CommandError::NotAnInteger)
}

// Function reference: COMMANDS-002
// Function name: dispatch
// Input: typed command and shared store handle.
// Output: typed RESP response.
// Description: Execute the command and map the result to the proper reply.
// Why it exists: This is the narrow boundary between protocol and storage code.
pub async fn dispatch(command: Command, store_handle: &StoreHandle) -> Response {
    match command {
        Command::Ping { message: None } => Response::SimpleString(Bytes::from_static(b"PONG")),
        Command::Ping {
            message: Some(message),
        } => Response::BulkString(Some(message)),
        Command::Get { key } => Response::BulkString(store::get(store_handle, &key).await),
        Command::Set {
            key,
            value,
            expiration,
        } => {
            let expires_at = match expiration {
                None => None,
                Some(duration) => match Instant::now().checked_add(duration) {
                    Some(deadline) => Some(deadline),
                    None => return CommandError::InvalidExpireTime("set").to_response(),
                },
            };
            store::set(store_handle, key, value, expires_at).await;
            Response::SimpleString(Bytes::from_static(b"OK"))
        }
        Command::Del { keys } => Response::Integer(store::delete(store_handle, &keys).await as i64),
        Command::Exists { keys } => {
            // Redis counts duplicates: EXISTS k k -> 2.
            let mut count = 0;
            for key in &keys {
                if store::exists(store_handle, key).await {
                    count += 1;
                }
            }
            Response::Integer(count)
        }
        Command::Expire { key, seconds } => {
            match store::expire(store_handle, &key, seconds).await {
                ExpireOutcome::Updated => Response::Integer(1),
                ExpireOutcome::Missing => Response::Integer(0),
            }
        }
        Command::Ttl { key } => Response::Integer(store::ttl(store_handle, &key).await),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(parts: &[&'static [u8]]) -> Frame<'static> {
        Frame::Array(parts.iter().map(|p| Frame::BulkString(Some(*p))).collect())
    }

    fn b(text: &'static str) -> Bytes {
        Bytes::from_static(text.as_bytes())
    }

    #[test]
    fn parses_every_command_case_insensitively() {
        assert_eq!(
            parse_command(request(&[b"ping"])),
            Ok(Command::Ping { message: None })
        );
        assert_eq!(
            parse_command(request(&[b"PiNg", b"hi"])),
            Ok(Command::Ping {
                message: Some(b("hi"))
            })
        );
        assert_eq!(
            parse_command(request(&[b"get", b"k"])),
            Ok(Command::Get { key: b("k") })
        );
        assert_eq!(
            parse_command(request(&[b"SET", b"k", b"v"])),
            Ok(Command::Set {
                key: b("k"),
                value: b("v"),
                expiration: None
            })
        );
        assert_eq!(
            parse_command(request(&[b"set", b"k", b"v", b"ex", b"10"])),
            Ok(Command::Set {
                key: b("k"),
                value: b("v"),
                expiration: Some(Duration::from_secs(10))
            })
        );
        assert_eq!(
            parse_command(request(&[b"SET", b"k", b"v", b"PX", b"1500"])),
            Ok(Command::Set {
                key: b("k"),
                value: b("v"),
                expiration: Some(Duration::from_millis(1500))
            })
        );
        assert_eq!(
            parse_command(request(&[b"DEL", b"a", b"b"])),
            Ok(Command::Del {
                keys: vec![b("a"), b("b")]
            })
        );
        assert_eq!(
            parse_command(request(&[b"EXISTS", b"a"])),
            Ok(Command::Exists { keys: vec![b("a")] })
        );
        assert_eq!(
            parse_command(request(&[b"expire", b"k", b"-1"])),
            Ok(Command::Expire {
                key: b("k"),
                seconds: -1
            })
        );
        assert_eq!(
            parse_command(request(&[b"TTL", b"k"])),
            Ok(Command::Ttl { key: b("k") })
        );
    }

    #[test]
    fn wrong_arity_is_reported_per_command() {
        let cases: [(&[&'static [u8]], &'static str); 9] = [
            (&[b"PING", b"a", b"b"], "ping"),
            (&[b"GET"], "get"),
            (&[b"GET", b"a", b"b"], "get"),
            (&[b"SET", b"k"], "set"),
            (&[b"DEL"], "del"),
            (&[b"EXISTS"], "exists"),
            (&[b"EXPIRE", b"k"], "expire"),
            (&[b"TTL"], "ttl"),
            (&[b"TTL", b"a", b"b"], "ttl"),
        ];
        for (parts, name) in cases {
            assert_eq!(
                parse_command(request(parts)),
                Err(CommandError::WrongArgumentCount(name)),
                "{parts:?}"
            );
        }
    }

    #[test]
    fn set_option_errors() {
        let cases: [(&[&'static [u8]], CommandError); 8] = [
            (&[b"SET", b"k", b"v", b"EX"], CommandError::SyntaxError),
            (&[b"SET", b"k", b"v", b"NX"], CommandError::SyntaxError),
            (
                &[b"SET", b"k", b"v", b"EX", b"1", b"PX", b"5"],
                CommandError::SyntaxError,
            ),
            (
                &[b"SET", b"k", b"v", b"EX", b"ten"],
                CommandError::NotAnInteger,
            ),
            (
                &[b"SET", b"k", b"v", b"EX", b"1.5"],
                CommandError::NotAnInteger,
            ),
            (
                &[b"SET", b"k", b"v", b"EX", b"0"],
                CommandError::InvalidExpireTime("set"),
            ),
            (
                &[b"SET", b"k", b"v", b"EX", b"-5"],
                CommandError::InvalidExpireTime("set"),
            ),
            (
                &[b"SET", b"k", b"v", b"PX", b"0"],
                CommandError::InvalidExpireTime("set"),
            ),
        ];
        for (parts, expected) in cases {
            assert_eq!(parse_command(request(parts)), Err(expected), "{parts:?}");
        }
        assert_eq!(
            parse_command(request(&[b"EXPIRE", b"k", b"soon"])),
            Err(CommandError::NotAnInteger)
        );
    }

    #[test]
    fn malformed_requests() {
        assert_eq!(
            parse_command(Frame::Array(vec![])),
            Err(CommandError::EmptyCommand)
        );
        assert_eq!(
            parse_command(Frame::SimpleString(b"PING")),
            Err(CommandError::InvalidRequest)
        );
        assert_eq!(
            parse_command(Frame::NullArray),
            Err(CommandError::InvalidRequest)
        );
        assert_eq!(
            parse_command(Frame::Array(vec![
                Frame::BulkString(Some(b"GET")),
                Frame::Integer(1)
            ])),
            Err(CommandError::InvalidRequest)
        );
        assert_eq!(
            parse_command(Frame::Array(vec![Frame::BulkString(None)])),
            Err(CommandError::InvalidRequest)
        );
        assert_eq!(
            parse_command(request(&[b"FLUSHALL"])),
            Err(CommandError::UnknownCommand("FLUSHALL".into()))
        );
    }

    #[test]
    fn error_messages_match_redis_wording() {
        let text = |e: CommandError| match e.to_response() {
            Response::Error(message) => String::from_utf8(message.to_vec()).unwrap(),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            text(CommandError::UnknownCommand("foo".into())),
            "ERR unknown command 'foo'"
        );
        assert_eq!(
            text(CommandError::WrongArgumentCount("get")),
            "ERR wrong number of arguments for 'get' command"
        );
        assert_eq!(text(CommandError::SyntaxError), "ERR syntax error");
        assert_eq!(
            text(CommandError::InvalidExpireTime("set")),
            "ERR invalid expire time in 'set' command"
        );
    }

    #[tokio::test]
    async fn dispatch_round_trip() {
        let store = store::new_store(100).unwrap();
        let run = |parts: &[&'static [u8]]| {
            let store = store.clone();
            let command = parse_command(request(parts)).unwrap();
            async move { dispatch(command, &store).await }
        };
        assert_eq!(run(&[b"PING"]).await, Response::SimpleString(b("PONG")));
        assert_eq!(
            run(&[b"PING", b"yo"]).await,
            Response::BulkString(Some(b("yo")))
        );
        assert_eq!(run(&[b"GET", b"k"]).await, Response::BulkString(None));
        assert_eq!(
            run(&[b"SET", b"k", b"v"]).await,
            Response::SimpleString(b("OK"))
        );
        assert_eq!(
            run(&[b"GET", b"k"]).await,
            Response::BulkString(Some(b("v")))
        );
        assert_eq!(
            run(&[b"EXISTS", b"k", b"k", b"nope"]).await,
            Response::Integer(2)
        );
        assert_eq!(run(&[b"TTL", b"k"]).await, Response::Integer(-1));
        assert_eq!(run(&[b"EXPIRE", b"k", b"100"]).await, Response::Integer(1));
        assert_eq!(run(&[b"TTL", b"k"]).await, Response::Integer(100));
        assert_eq!(
            run(&[b"EXPIRE", b"nope", b"100"]).await,
            Response::Integer(0)
        );
        assert_eq!(run(&[b"DEL", b"k", b"nope"]).await, Response::Integer(1));
        assert_eq!(run(&[b"TTL", b"k"]).await, Response::Integer(-2));
    }
}
