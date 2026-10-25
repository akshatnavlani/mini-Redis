// RESP2 response encoder.
use std::fmt::Write as _;

use bytes::{BufMut, Bytes, BytesMut};

use super::Response;

// Function reference: RESP-ENCODER-001
// Function name: encode_into
// Input: a typed RESP response and an output buffer.
// Output: the encoded response appended to the buffer.
// Description: Serialize every supported response type with its correct prefix,
// length, payload, and CRLF terminator.
// Why it exists: The server appends every reply for a batch of pipelined
// requests into one buffer and writes it with one syscall.
pub fn encode_into(response: &Response, buffer: &mut BytesMut) {
    match response {
        Response::SimpleString(value) => {
            buffer.put_u8(b'+');
            buffer.extend_from_slice(value);
            buffer.extend_from_slice(b"\r\n");
        }
        Response::Error(value) => {
            buffer.put_u8(b'-');
            buffer.extend_from_slice(value);
            buffer.extend_from_slice(b"\r\n");
        }
        Response::Integer(value) => {
            // BytesMut implements fmt::Write and grows as needed, so this
            // cannot fail.
            let _ = write!(buffer, ":{value}\r\n");
        }
        Response::BulkString(None) => buffer.extend_from_slice(b"$-1\r\n"),
        Response::BulkString(Some(payload)) => {
            // Length is the byte count, not the character count.
            buffer.reserve(payload.len() + 16);
            let _ = write!(buffer, "${}\r\n", payload.len());
            buffer.extend_from_slice(payload);
            buffer.extend_from_slice(b"\r\n");
        }
        Response::Array(elements) => {
            let _ = write!(buffer, "*{}\r\n", elements.len());
            for element in elements {
                encode_into(element, buffer);
            }
        }
    }
}

// Function reference: RESP-ENCODER-002
// Function name: encode_frame
// Input: a typed RESP response.
// Output: one encoded RESP2 response as bytes.
// Description: Convenience wrapper around `encode_into` for a single reply.
pub fn encode_frame(response: &Response) -> Bytes {
    let mut buffer = BytesMut::new();
    encode_into(response, &mut buffer);
    buffer.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::{Frame, FrameParseResult, parse_frame};

    fn encoded(response: Response) -> Vec<u8> {
        encode_frame(&response).to_vec()
    }

    #[test]
    fn exact_bytes_for_each_type() {
        assert_eq!(
            encoded(Response::SimpleString(Bytes::from_static(b"OK"))),
            b"+OK\r\n"
        );
        assert_eq!(
            encoded(Response::Error(Bytes::from_static(b"ERR bad"))),
            b"-ERR bad\r\n"
        );
        assert_eq!(encoded(Response::Integer(0)), b":0\r\n");
        assert_eq!(encoded(Response::Integer(-2)), b":-2\r\n");
        assert_eq!(
            encoded(Response::Integer(i64::MIN)),
            b":-9223372036854775808\r\n"
        );
        assert_eq!(
            encoded(Response::BulkString(Some(Bytes::from_static(b"hello")))),
            b"$5\r\nhello\r\n"
        );
        assert_eq!(
            encoded(Response::BulkString(Some(Bytes::new()))),
            b"$0\r\n\r\n"
        );
        assert_eq!(encoded(Response::BulkString(None)), b"$-1\r\n");
        assert_eq!(encoded(Response::Array(vec![])), b"*0\r\n");
        assert_eq!(
            encoded(Response::Array(vec![
                Response::Integer(1),
                Response::BulkString(None),
                Response::Array(vec![Response::SimpleString(Bytes::from_static(b"x"))]),
            ])),
            b"*3\r\n:1\r\n$-1\r\n*1\r\n+x\r\n"
        );
    }

    #[test]
    fn bulk_length_counts_bytes_not_chars() {
        let text = "héllo"; // 6 bytes, 5 chars
        assert_eq!(
            encoded(Response::BulkString(Some(Bytes::from(text)))),
            b"$6\r\nh\xc3\xa9llo\r\n"
        );
    }

    #[test]
    fn binary_payload_round_trips_through_parser() {
        let payload: Vec<u8> = (0u8..=255).collect();
        let bytes = encode_frame(&Response::BulkString(Some(Bytes::from(payload.clone()))));
        match parse_frame(&bytes, 0).unwrap() {
            FrameParseResult::Complete {
                frame,
                next_position,
            } => {
                assert_eq!(frame, Frame::BulkString(Some(&payload)));
                assert_eq!(next_position, bytes.len());
            }
            FrameParseResult::Incomplete => panic!("incomplete"),
        }
    }

    #[test]
    fn encode_into_appends() {
        let mut buffer = BytesMut::new();
        encode_into(&Response::Integer(1), &mut buffer);
        encode_into(
            &Response::SimpleString(Bytes::from_static(b"OK")),
            &mut buffer,
        );
        assert_eq!(&buffer[..], b":1\r\n+OK\r\n");
    }
}
