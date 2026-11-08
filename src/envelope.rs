use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::ClusterDataEnvelopeError;

const DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES: usize = 8;
pub struct ClusterDataEnvelope {
    pub timestamp: u64,
    pub data: Box<[u8]>,
}

impl ClusterDataEnvelope {
    pub fn new(data: &[u8]) -> Self {
        Self {
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("Clock may have gone backwards")
                .as_millis() as u64,
            data: Box::from(data),
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ClusterDataEnvelopeError> {
        if bytes.len() < DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES {
            return Err(ClusterDataEnvelopeError::UndersizedEnvelope);
        }

        let timestamp: [u8; DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES] =
            bytes[0..DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES].try_into()?;
        let timestamp = u64::from_be_bytes(timestamp);

        let data = &bytes[DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES..];

        Ok(Self {
            timestamp,
            data: Box::from(data),
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut vec: Vec<u8> =
            Vec::with_capacity(DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES + self.data.len());
        vec.extend_from_slice(&self.timestamp.to_be_bytes());
        vec.extend_from_slice(&self.data);

        vec
    }
}
