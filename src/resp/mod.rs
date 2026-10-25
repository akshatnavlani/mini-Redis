// RESP protocol module boundary.
//
// `parser` turns received bytes into borrowed `Frame`s; `encoder` turns owned
// `Response`s back into RESP2 bytes. Requests are borrowed (zero-copy view of
// the socket buffer) while responses are owned, because a response may outlive
// the buffer it was computed from.
use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    SimpleString(Bytes),
    Error(Bytes),
    Integer(i64),
    BulkString(Option<Bytes>),
    Array(Vec<Response>),
}

mod encoder;
mod parser;

pub use encoder::{encode_frame, encode_into};
pub use parser::{
    Frame, FrameParseResult, MAX_ARRAY_LENGTH, MAX_BULK_LENGTH, MAX_NESTING_DEPTH, ParseError,
    parse_frame,
};
