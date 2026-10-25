// Incremental RESP2 parser.
//
// The parser never consumes bytes itself: it borrows the receive buffer,
// returns the decoded frame (whose byte slices point into that buffer) and the
// position just past the frame. The caller decides when to drop those bytes.
// This keeps parsing zero-copy and lets the server drain many pipelined frames
// from one read before touching the buffer.

/// Largest bulk string accepted (same default as Redis' proto-max-bulk-len).
pub const MAX_BULK_LENGTH: usize = 512 * 1024 * 1024;
/// Largest array element count accepted (Redis rejects multibulk > 1024*1024
/// for inline-unauthenticated clients; we apply it to everyone).
pub const MAX_ARRAY_LENGTH: usize = 1024 * 1024;
/// Maximum nesting of arrays, so `*1\r\n*1\r\n...` cannot overflow the stack.
pub const MAX_NESTING_DEPTH: usize = 32;

#[derive(Debug, PartialEq, Eq)]
pub enum Frame<'a> {
    SimpleString(&'a [u8]),
    Error(&'a [u8]),
    Integer(i64),
    /// `$-1\r\n` is `BulkString(None)` (the RESP2 null bulk string).
    BulkString(Option<&'a [u8]>),
    Array(Vec<Frame<'a>>),
    /// `*-1\r\n`, the RESP2 null array.
    NullArray,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FrameParseResult<'a> {
    Complete {
        frame: Frame<'a>,
        next_position: usize,
    },
    Incomplete,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    /// `start_position` was past the end of the input.
    InvalidStartPosition,
    /// A line ended with a bare `\n` or `\r`, or a bulk payload was not
    /// followed by `\r\n`.
    InvalidLineEnding,
    /// The first byte of a frame is not one of `+ - : $ *`.
    InvalidPrefix(u8),
    /// A length header was not a valid number.
    InvalidLength,
    /// An integer frame did not contain a valid i64.
    InvalidInteger,
    /// A bulk or array length exceeded the configured limits.
    TooLarge,
    /// Arrays were nested deeper than `MAX_NESTING_DEPTH`.
    TooDeep,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            ParseError::InvalidStartPosition => "invalid start position",
            ParseError::InvalidLineEnding => "expected CRLF line ending",
            ParseError::InvalidPrefix(_) => "invalid frame type byte",
            ParseError::InvalidLength => "invalid length",
            ParseError::InvalidInteger => "invalid integer",
            ParseError::TooLarge => "length exceeds limit",
            ParseError::TooDeep => "arrays nested too deeply",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for ParseError {}

// Function reference: RESP-PARSER-001
// Function name: parse_frame
// Input: received-byte buffer and the offset where the next frame starts.
// Output: one frame plus the offset after it, incomplete input, or an error.
// Description: Inspect the leading RESP prefix and parse one complete frame.
// Why it exists: A single read can contain part of a command, one command, or
// many pipelined commands.
pub fn parse_frame(
    input: &[u8],
    start_position: usize,
) -> Result<FrameParseResult<'_>, ParseError> {
    if start_position > input.len() {
        return Err(ParseError::InvalidStartPosition);
    }
    match parse_frame_at(input, start_position, 0)? {
        Some((frame, next_position)) => Ok(FrameParseResult::Complete {
            frame,
            next_position,
        }),
        None => Ok(FrameParseResult::Incomplete),
    }
}

/// `Ok(None)` means "need more bytes".
fn parse_frame_at(
    input: &[u8],
    start_position: usize,
    depth: usize,
) -> Result<Option<(Frame<'_>, usize)>, ParseError> {
    let Some(&prefix) = input.get(start_position) else {
        return Ok(None);
    };
    let Some((line, after_line)) = parse_line(input, start_position + 1)? else {
        return Ok(None);
    };
    match prefix {
        b'+' => Ok(Some((Frame::SimpleString(line), after_line))),
        b'-' => Ok(Some((Frame::Error(line), after_line))),
        b':' => {
            let number = parse_i64(line).ok_or(ParseError::InvalidInteger)?;
            Ok(Some((Frame::Integer(number), after_line)))
        }
        b'$' => {
            let Some(length) = parse_length(line)? else {
                return Ok(Some((Frame::BulkString(None), after_line)));
            };
            if length > MAX_BULK_LENGTH {
                return Err(ParseError::TooLarge);
            }
            let payload_end = after_line + length;
            let frame_end = payload_end + 2;
            if frame_end > input.len() {
                // A lone trailing '\r' can still be validated early.
                if input.len() == payload_end + 1 && input[payload_end] != b'\r' {
                    return Err(ParseError::InvalidLineEnding);
                }
                return Ok(None);
            }
            if &input[payload_end..frame_end] != b"\r\n" {
                return Err(ParseError::InvalidLineEnding);
            }
            Ok(Some((
                Frame::BulkString(Some(&input[after_line..payload_end])),
                frame_end,
            )))
        }
        b'*' => {
            let Some(count) = parse_length(line)? else {
                return Ok(Some((Frame::NullArray, after_line)));
            };
            if count > MAX_ARRAY_LENGTH {
                return Err(ParseError::TooLarge);
            }
            if depth >= MAX_NESTING_DEPTH {
                return Err(ParseError::TooDeep);
            }
            // Never trust the declared count for the allocation size: a client
            // could announce a million elements and send none of them.
            let mut elements = Vec::with_capacity(count.min(64));
            let mut position = after_line;
            for _ in 0..count {
                match parse_frame_at(input, position, depth + 1)? {
                    Some((element, next_position)) => {
                        elements.push(element);
                        position = next_position;
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((Frame::Array(elements), position)))
        }
        other => Err(ParseError::InvalidPrefix(other)),
    }
}

// Function reference: RESP-PARSER-002
// Function name: parse_line
// Input: byte slice and starting offset.
// Output: the line (without CRLF) and the position after CRLF, or None when
// the terminator has not arrived yet.
// Description: Locate a valid RESP line terminator without reading beyond the
// available bytes.
// Why it exists: RESP requires CRLF, and accepting a bare CR or LF causes
// stream desynchronization.
fn parse_line(input: &[u8], start_position: usize) -> Result<Option<(&[u8], usize)>, ParseError> {
    let mut position = start_position;
    while position < input.len() {
        match input[position] {
            b'\r' => {
                return match input.get(position + 1) {
                    None => Ok(None),
                    Some(b'\n') => Ok(Some((&input[start_position..position], position + 2))),
                    Some(_) => Err(ParseError::InvalidLineEnding),
                };
            }
            b'\n' => return Err(ParseError::InvalidLineEnding),
            _ => position += 1,
        }
    }
    Ok(None)
}

/// Parses a bulk/array length header. `-1` means null (`Ok(None)`).
fn parse_length(line: &[u8]) -> Result<Option<usize>, ParseError> {
    if line == b"-1" {
        return Ok(None);
    }
    if line.is_empty() || line.len() > 19 || !line.iter().all(u8::is_ascii_digit) {
        return Err(ParseError::InvalidLength);
    }
    let mut value: usize = 0;
    for digit in line {
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add(usize::from(digit - b'0')))
            .ok_or(ParseError::InvalidLength)?;
    }
    Ok(Some(value))
}

fn parse_i64(line: &[u8]) -> Option<i64> {
    std::str::from_utf8(line).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete(input: &[u8]) -> (Frame<'_>, usize) {
        match parse_frame(input, 0) {
            Ok(FrameParseResult::Complete {
                frame,
                next_position,
            }) => (frame, next_position),
            other => panic!("expected complete frame for {input:?}, got {other:?}"),
        }
    }

    fn incomplete(input: &[u8]) {
        assert_eq!(
            parse_frame(input, 0),
            Ok(FrameParseResult::Incomplete),
            "input {:?}",
            String::from_utf8_lossy(input)
        );
    }

    fn error(input: &[u8]) -> ParseError {
        match parse_frame(input, 0) {
            Err(error) => error,
            other => panic!("expected error for {input:?}, got {other:?}"),
        }
    }

    #[test]
    fn simple_string() {
        assert_eq!(complete(b"+OK\r\n"), (Frame::SimpleString(b"OK"), 5));
        assert_eq!(complete(b"+\r\n"), (Frame::SimpleString(b""), 3));
    }

    #[test]
    fn error_frame() {
        assert_eq!(complete(b"-ERR boom\r\n"), (Frame::Error(b"ERR boom"), 11));
    }

    #[test]
    fn integers() {
        assert_eq!(complete(b":0\r\n").0, Frame::Integer(0));
        assert_eq!(complete(b":-42\r\n").0, Frame::Integer(-42));
        assert_eq!(
            complete(b":9223372036854775807\r\n").0,
            Frame::Integer(i64::MAX)
        );
        assert_eq!(
            complete(b":-9223372036854775808\r\n").0,
            Frame::Integer(i64::MIN)
        );
        assert_eq!(error(b":abc\r\n"), ParseError::InvalidInteger);
        assert_eq!(error(b":\r\n"), ParseError::InvalidInteger);
        assert_eq!(
            error(b":9223372036854775808\r\n"),
            ParseError::InvalidInteger
        );
    }

    #[test]
    fn bulk_strings() {
        assert_eq!(
            complete(b"$5\r\nhello\r\n"),
            (Frame::BulkString(Some(b"hello")), 11)
        );
        assert_eq!(complete(b"$0\r\n\r\n"), (Frame::BulkString(Some(b"")), 6));
        assert_eq!(complete(b"$-1\r\n"), (Frame::BulkString(None), 5));
    }

    #[test]
    fn bulk_strings_are_binary_safe() {
        // CR, LF, NUL and non-UTF-8 bytes inside the payload must survive,
        // because the length header, not a delimiter, bounds the payload.
        let mut input = b"$8\r\n".to_vec();
        let payload = [b'a', b'\r', b'\n', 0, 0xff, 0xfe, b'\r', b'\n'];
        input.extend_from_slice(&payload);
        input.extend_from_slice(b"\r\n");
        assert_eq!(complete(&input).0, Frame::BulkString(Some(&payload)));
    }

    #[test]
    fn arrays() {
        let input = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
        let (frame, next) = complete(input);
        assert_eq!(next, input.len());
        assert_eq!(
            frame,
            Frame::Array(vec![
                Frame::BulkString(Some(b"SET")),
                Frame::BulkString(Some(b"key")),
                Frame::BulkString(Some(b"value")),
            ])
        );
        assert_eq!(complete(b"*0\r\n").0, Frame::Array(vec![]));
        assert_eq!(complete(b"*-1\r\n").0, Frame::NullArray);
    }

    #[test]
    fn mixed_and_nested_arrays() {
        let input = b"*4\r\n:1\r\n+two\r\n$-1\r\n*2\r\n-ERR x\r\n*0\r\n";
        assert_eq!(
            complete(input),
            (
                Frame::Array(vec![
                    Frame::Integer(1),
                    Frame::SimpleString(b"two"),
                    Frame::BulkString(None),
                    Frame::Array(vec![Frame::Error(b"ERR x"), Frame::Array(vec![])]),
                ]),
                input.len()
            )
        );
    }

    #[test]
    fn every_strict_prefix_is_incomplete() {
        let frames: [&[u8]; 6] = [
            b"+OK\r\n",
            b":123\r\n",
            b"$5\r\nhello\r\n",
            b"$-1\r\n",
            b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
            b"*2\r\n*1\r\n:1\r\n$2\r\nhi\r\n",
        ];
        for frame in frames {
            for cut in 0..frame.len() {
                incomplete(&frame[..cut]);
            }
            assert_eq!(complete(frame).1, frame.len());
        }
    }

    #[test]
    fn pipelined_frames_are_parsed_one_at_a_time() {
        let input = b"+a\r\n:2\r\n$1\r\nc\r\n*1\r\n$4\r\nPING\r\n+partial";
        let mut position = 0;
        let mut frames = Vec::new();
        while let FrameParseResult::Complete {
            frame,
            next_position,
        } = parse_frame(input, position).unwrap()
        {
            frames.push(frame);
            position = next_position;
        }
        assert_eq!(
            frames,
            vec![
                Frame::SimpleString(b"a"),
                Frame::Integer(2),
                Frame::BulkString(Some(b"c")),
                Frame::Array(vec![Frame::BulkString(Some(b"PING"))]),
            ]
        );
        // The unterminated "+partial" stays unconsumed.
        assert_eq!(&input[position..], b"+partial");
    }

    #[test]
    fn malformed_line_endings() {
        assert_eq!(error(b"+OK\n"), ParseError::InvalidLineEnding);
        assert_eq!(error(b"+OK\rX\n"), ParseError::InvalidLineEnding);
        assert_eq!(error(b"$3\r\nabcXY"), ParseError::InvalidLineEnding);
        assert_eq!(error(b"$3\r\nabcX"), ParseError::InvalidLineEnding);
        assert_eq!(error(b"$3\r\nabcd\r\n"), ParseError::InvalidLineEnding);
    }

    #[test]
    fn malformed_lengths_and_prefixes() {
        assert_eq!(error(b"?what\r\n"), ParseError::InvalidPrefix(b'?'));
        assert_eq!(error(b"PING\r\n"), ParseError::InvalidPrefix(b'P'));
        assert_eq!(error(b"$abc\r\n"), ParseError::InvalidLength);
        assert_eq!(error(b"$-2\r\n"), ParseError::InvalidLength);
        assert_eq!(error(b"$\r\n"), ParseError::InvalidLength);
        assert_eq!(error(b"*x\r\n"), ParseError::InvalidLength);
        assert_eq!(
            error(b"$99999999999999999999\r\n"),
            ParseError::InvalidLength
        );
        // Malformed element inside an array is reported, not skipped.
        assert_eq!(
            error(b"*2\r\n$1\r\na\r\n!\r\n"),
            ParseError::InvalidPrefix(b'!')
        );
    }

    #[test]
    fn hostile_lengths_are_rejected_without_allocating() {
        assert_eq!(error(b"$999999999999\r\n"), ParseError::TooLarge);
        assert_eq!(error(b"*999999999999\r\n"), ParseError::TooLarge);
        // A plausible count with no elements yet is just incomplete; the
        // parser must not pre-allocate a million slots for it.
        incomplete(b"*1000000\r\n");
        let deep = b"*1\r\n".repeat(MAX_NESTING_DEPTH + 1);
        assert_eq!(error(&deep), ParseError::TooDeep);
    }

    #[test]
    fn start_position_is_respected() {
        let input = b"+skip\r\n:7\r\n";
        assert_eq!(
            parse_frame(input, 7),
            Ok(FrameParseResult::Complete {
                frame: Frame::Integer(7),
                next_position: input.len()
            })
        );
        assert_eq!(
            parse_frame(input, input.len()),
            Ok(FrameParseResult::Incomplete)
        );
        assert_eq!(
            parse_frame(input, input.len() + 1),
            Err(ParseError::InvalidStartPosition)
        );
    }
}
