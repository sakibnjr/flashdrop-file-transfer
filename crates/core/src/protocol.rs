use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAGIC: &[u8; 4] = b"FLSH";
pub const PROTOCOL_VERSION: u8 = 1;

/// 1 MiB streaming buffer: maximizes LAN throughput while keeping RAM tiny (~2-4 MB total).
pub const STREAM_BUF_SIZE: usize = 1024 * 1024;

/// Maximum metadata frame size (4 MiB) to guard against malformed packets.
const MAX_META_LEN: usize = 4 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Invalid protocol magic")]
    InvalidMagic,
    #[error("Unsupported protocol version: {0}")]
    UnsupportedVersion(u8),
    #[error("Metadata too large: {0} bytes")]
    MetadataTooLarge(usize),
    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("Transfer rejected by receiver")]
    Rejected,
    #[error("Integrity check failed (BLAKE3 mismatch) for {0}")]
    HashMismatch(String),
    #[error("Unexpected response code: {0}")]
    UnexpectedCode(u8),
    #[error("Invalid file path: {0}")]
    InvalidPath(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    pub name: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferOffer {
    pub sender_id: String,
    pub sender_name: String,
    pub files: Vec<FileMeta>,
    pub total_bytes: u64,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseCode {
    Accept = 1,
    Reject = 2,
    Ok = 3,
    HashError = 4,
}

impl TryFrom<u8> for ResponseCode {
    type Error = ProtocolError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Accept),
            2 => Ok(Self::Reject),
            3 => Ok(Self::Ok),
            4 => Ok(Self::HashError),
            other => Err(ProtocolError::UnexpectedCode(other)),
        }
    }
}

pub async fn write_offer<W: AsyncWrite + Unpin>(
    writer: &mut W,
    offer: &TransferOffer,
) -> Result<(), ProtocolError> {
    let payload = serde_json::to_vec(offer)?;
    if payload.len() > MAX_META_LEN {
        return Err(ProtocolError::MetadataTooLarge(payload.len()));
    }
    writer.write_all(MAGIC).await?;
    writer.write_u8(PROTOCOL_VERSION).await?;
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

pub async fn read_offer<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<TransferOffer, ProtocolError> {
    let mut magic = [0u8; 4];
    reader.read_exact(&mut magic).await?;
    if &magic != MAGIC {
        return Err(ProtocolError::InvalidMagic);
    }
    let version = reader.read_u8().await?;
    if version != PROTOCOL_VERSION {
        return Err(ProtocolError::UnsupportedVersion(version));
    }
    let len = reader.read_u32().await? as usize;
    if len > MAX_META_LEN {
        return Err(ProtocolError::MetadataTooLarge(len));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    let offer: TransferOffer = serde_json::from_slice(&buf)?;
    Ok(offer)
}

pub async fn write_response<W: AsyncWrite + Unpin>(
    writer: &mut W,
    code: ResponseCode,
) -> Result<(), ProtocolError> {
    writer.write_u8(code as u8).await?;
    writer.flush().await?;
    Ok(())
}

pub async fn read_response<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<ResponseCode, ProtocolError> {
    let byte = reader.read_u8().await?;
    ResponseCode::try_from(byte)
}
