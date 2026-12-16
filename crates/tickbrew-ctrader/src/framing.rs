//! Open API framing. TCP: 4-byte big-endian length, then the serialized `ProtoMessage`.
//! WebSocket: one serialized `ProtoMessage` per message, no prefix.

use prost::Message;

use crate::pb::ProtoMessage;

/// Largest accepted TCP frame body in bytes; a larger length prefix is treated as corruption.
pub const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// Framing failure.
#[derive(Debug)]
pub enum FrameError {
    /// The length prefix (or an outgoing message) exceeds [`MAX_FRAME_SIZE`].
    FrameTooLarge { len: usize },
    /// The frame body is not a valid `ProtoMessage`.
    Decode(prost::DecodeError),
    /// A zero-length frame or message.
    EmptyFrame,
    /// The envelope has `payload_type` 0, which no Open API message uses.
    ZeroPayloadType,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FrameTooLarge { len } => {
                write!(
                    f,
                    "frame of {len} bytes exceeds the {MAX_FRAME_SIZE} byte limit"
                )
            }
            Self::Decode(e) => write!(f, "invalid ProtoMessage: {e}"),
            Self::EmptyFrame => write!(f, "empty frame"),
            Self::ZeroPayloadType => write!(f, "ProtoMessage with payload type 0"),
        }
    }
}

impl std::error::Error for FrameError {}

/// Wraps `msg` into the `ProtoMessage` envelope with the given payload type.
pub fn wrap<M: Message>(payload_type: u32, msg: &M, client_msg_id: Option<String>) -> ProtoMessage {
    ProtoMessage {
        payload_type,
        payload: Some(msg.encode_to_vec()),
        client_msg_id,
    }
}

/// Encodes one TCP frame.
pub fn encode_tcp(msg: &ProtoMessage) -> Result<Vec<u8>, FrameError> {
    let len = msg.encoded_len();
    if len > MAX_FRAME_SIZE {
        return Err(FrameError::FrameTooLarge { len });
    }
    let mut out = Vec::with_capacity(4 + len);
    out.extend_from_slice(&(len as u32).to_be_bytes());
    msg.encode(&mut out).expect("buffer has enough capacity");
    Ok(out)
}

/// Incremental TCP decoder: returns `Ok(None)` (consuming nothing) until `buf` holds a whole
/// frame, then removes that frame from the front of `buf` and returns its message.
pub fn decode_tcp(buf: &mut Vec<u8>) -> Result<Option<ProtoMessage>, FrameError> {
    let Some(prefix) = buf.first_chunk::<4>() else {
        return Ok(None);
    };
    let len = u32::from_be_bytes(*prefix) as usize;
    if len > MAX_FRAME_SIZE {
        return Err(FrameError::FrameTooLarge { len });
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let msg = decode_body(&buf[4..4 + len])?;
    buf.drain(..4 + len);
    Ok(Some(msg))
}

/// Encodes one WebSocket message body.
pub fn encode_ws(msg: &ProtoMessage) -> Vec<u8> {
    msg.encode_to_vec()
}

/// Decodes one WebSocket message body.
pub fn decode_ws(bytes: &[u8]) -> Result<ProtoMessage, FrameError> {
    decode_body(bytes)
}

fn decode_body(bytes: &[u8]) -> Result<ProtoMessage, FrameError> {
    if bytes.is_empty() {
        return Err(FrameError::EmptyFrame);
    }
    let msg = ProtoMessage::decode(bytes).map_err(FrameError::Decode)?;
    if msg.payload_type == 0 {
        return Err(FrameError::ZeroPayloadType);
    }
    Ok(msg)
}
