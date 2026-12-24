use std::fmt;
use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const FRAME_LEN: usize = 1;
pub const HEADER_LEN: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Frame {
    AcquireGui,
    Ack,
    Busy,
}

impl Frame {
    fn code(self) -> u8 {
        match self {
            Self::AcquireGui => 1,
            Self::Ack => 2,
            Self::Busy => 3,
        }
    }

    fn from_code(code: u8) -> Result<Self, ProtocolError> {
        match code {
            1 => Ok(Self::AcquireGui),
            2 => Ok(Self::Ack),
            3 => Ok(Self::Busy),
            other => Err(ProtocolError::UnknownFrame(other)),
        }
    }
}

#[derive(Debug)]
pub enum ProtocolError {
    Io(io::Error),
    Truncated,
    Oversized(usize),
    InvalidLength(usize),
    UnknownFrame(u8),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "I/O: {error}"),
            Self::Truncated => f.write_str("truncated frame"),
            Self::Oversized(size) => write!(f, "oversized frame ({size} bytes)"),
            Self::InvalidLength(size) => write!(f, "invalid frame length {size}"),
            Self::UnknownFrame(code) => write!(f, "unknown frame code {code}"),
        }
    }
}

impl std::error::Error for ProtocolError {}

impl From<io::Error> for ProtocolError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn encode_frame(frame: Frame) -> [u8; HEADER_LEN + FRAME_LEN] {
    [0, FRAME_LEN as u8, frame.code()]
}

pub fn decode_frame(bytes: &[u8]) -> Result<Frame, ProtocolError> {
    if bytes.len() < HEADER_LEN {
        return Err(ProtocolError::Truncated);
    }
    let len = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
    if len > FRAME_LEN {
        return Err(ProtocolError::Oversized(len));
    }
    if len != FRAME_LEN {
        return Err(ProtocolError::InvalidLength(len));
    }
    if bytes.len() < HEADER_LEN + len {
        return Err(ProtocolError::Truncated);
    }
    if bytes.len() != HEADER_LEN + len {
        return Err(ProtocolError::Oversized(bytes.len() - HEADER_LEN));
    }
    Frame::from_code(bytes[HEADER_LEN])
}

/// Reads one command/response. A clean EOF before the length prefix is `None`;
/// EOF anywhere inside a frame is an error.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Frame>, ProtocolError> {
    let mut header = [0u8; HEADER_LEN];
    match reader.read(&mut header[..1]).await? {
        0 => return Ok(None),
        1 => {}
        _ => unreachable!(),
    }
    if let Err(error) = reader.read_exact(&mut header[1..]).await {
        return Err(if error.kind() == io::ErrorKind::UnexpectedEof {
            ProtocolError::Truncated
        } else {
            ProtocolError::Io(error)
        });
    }
    let len = u16::from_be_bytes(header) as usize;
    if len > FRAME_LEN {
        return Err(ProtocolError::Oversized(len));
    }
    if len != FRAME_LEN {
        return Err(ProtocolError::InvalidLength(len));
    }
    let mut body = [0u8; FRAME_LEN];
    if let Err(error) = reader.read_exact(&mut body).await {
        return Err(if error.kind() == io::ErrorKind::UnexpectedEof {
            ProtocolError::Truncated
        } else {
            ProtocolError::Io(error)
        });
    }
    Frame::from_code(body[0]).map(Some)
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: Frame,
) -> Result<(), ProtocolError> {
    writer.write_all(&encode_frame(frame)).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_all_frames() {
        for frame in [Frame::AcquireGui, Frame::Ack, Frame::Busy] {
            assert_eq!(decode_frame(&encode_frame(frame)).unwrap(), frame);
        }
    }

    #[test]
    fn rejects_truncated_frames() {
        assert!(matches!(decode_frame(&[]), Err(ProtocolError::Truncated)));
        assert!(matches!(decode_frame(&[0]), Err(ProtocolError::Truncated)));
        assert!(matches!(decode_frame(&[0, 1]), Err(ProtocolError::Truncated)));
    }

    #[test]
    fn rejects_oversized_and_invalid_frames() {
        assert!(matches!(
            decode_frame(&[0, 2, 1, 0]),
            Err(ProtocolError::Oversized(2))
        ));
        assert!(matches!(
            decode_frame(&[0, 1, 1, 0]),
            Err(ProtocolError::Oversized(2))
        ));
        assert!(matches!(
            decode_frame(&[0, 0]),
            Err(ProtocolError::InvalidLength(0))
        ));
        assert!(matches!(
            decode_frame(&[0, 1, 255]),
            Err(ProtocolError::UnknownFrame(255))
        ));
    }

    #[tokio::test]
    async fn async_reader_distinguishes_clean_eof_and_truncation() {
        let mut empty: &[u8] = &[];
        assert_eq!(read_frame(&mut empty).await.unwrap(), None);
        let mut truncated: &[u8] = &[0, 1];
        assert!(matches!(
            read_frame(&mut truncated).await,
            Err(ProtocolError::Truncated)
        ));
        let mut oversized: &[u8] = &[0xff, 0xff];
        assert!(matches!(
            read_frame(&mut oversized).await,
            Err(ProtocolError::Oversized(65535))
        ));
    }
}
