use std::{
    hash::Hash,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{
    droplet::transport_types::keys_internal_response::{
        KeyEntry, key_entry::RpcClusterDataEnvelopeHeader,
    },
    error::{ClusterDataEnvelopeError, RpcDecodeError},
};

const DATA_ENVELOPE_TOMBSTONE_FLAG_SIZE_BYTES: usize = 1;
const DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES: usize = 8;

const DATA_ENVELOPE_HEADER_SIZE_BYTES: usize = 9;

impl KeyEntry {
    pub fn new(key: Box<[u8]>, header: ClusterDataEnvelopeHeader) -> Self {
        Self {
            key: key.into_vec(),
            header: Some(RpcClusterDataEnvelopeHeader::from(header)),
        }
    }

    pub fn header(&self) -> Result<RpcClusterDataEnvelopeHeader, ClusterDataEnvelopeError> {
        self.header.ok_or(ClusterDataEnvelopeError::RpcDecodeError(
            RpcDecodeError::MissingField(String::from("header")),
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterDataEnvelopeHeader {
    pub is_tombstone: u8, // 0 - false, 1 - true
    pub timestamp: u64,
}

impl From<ClusterDataEnvelopeHeader> for RpcClusterDataEnvelopeHeader {
    fn from(value: ClusterDataEnvelopeHeader) -> Self {
        RpcClusterDataEnvelopeHeader {
            is_tombstone: (value.is_tombstone & 0x1) == 0x1,
            timestamp: value.timestamp,
        }
    }
}

impl From<RpcClusterDataEnvelopeHeader> for ClusterDataEnvelopeHeader {
    fn from(value: RpcClusterDataEnvelopeHeader) -> Self {
        Self {
            is_tombstone: if value.is_tombstone { 1 } else { 0 },
            timestamp: value.timestamp,
        }
    }
}

impl Hash for ClusterDataEnvelopeHeader {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.is_tombstone.hash(state);
        self.timestamp.hash(state);
    }
}

impl ClusterDataEnvelopeHeader {
    fn new(is_tombstone: u8) -> Self {
        Self::with_timestamp(is_tombstone, Self::get_timestamp())
    }

    fn with_timestamp(is_tombstone: u8, timestamp: u64) -> Self {
        Self {
            is_tombstone,
            timestamp,
        }
    }

    pub fn encode(&self) -> [u8; DATA_ENVELOPE_HEADER_SIZE_BYTES] {
        let mut buf = [0u8; DATA_ENVELOPE_HEADER_SIZE_BYTES];

        buf[0..DATA_ENVELOPE_TOMBSTONE_FLAG_SIZE_BYTES]
            .copy_from_slice(&self.is_tombstone.to_be_bytes());
        buf[DATA_ENVELOPE_TOMBSTONE_FLAG_SIZE_BYTES..DATA_ENVELOPE_HEADER_SIZE_BYTES]
            .copy_from_slice(&self.timestamp.to_be_bytes());

        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ClusterDataEnvelopeError> {
        if bytes.len() < DATA_ENVELOPE_HEADER_SIZE_BYTES {
            return Err(ClusterDataEnvelopeError::UndersizedEnvelopeHeader);
        }

        let is_tombstone: [u8; DATA_ENVELOPE_TOMBSTONE_FLAG_SIZE_BYTES] =
            bytes[0..DATA_ENVELOPE_TOMBSTONE_FLAG_SIZE_BYTES].try_into()?;
        let is_tombstone = u8::from_be_bytes(is_tombstone);

        let timestamp: [u8; DATA_ENVELOPE_TIMESTAMP_SIZE_BYTES] = bytes
            [DATA_ENVELOPE_TOMBSTONE_FLAG_SIZE_BYTES..DATA_ENVELOPE_HEADER_SIZE_BYTES]
            .try_into()?;
        let timestamp = u64::from_be_bytes(timestamp);

        Ok(Self {
            is_tombstone,
            timestamp,
        })
    }

    fn get_timestamp() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Clock may have gone backwards")
            .as_nanos() as u64
    }

    pub fn is_tombstone(&self) -> bool {
        (self.is_tombstone & 0x1) == 0x1
    }
}

#[derive(Debug, PartialEq)]
pub struct ClusterDataEnvelope {
    pub header: ClusterDataEnvelopeHeader,
    pub data: Box<[u8]>,
}

impl ClusterDataEnvelope {
    pub fn new(data: &[u8]) -> Self {
        Self {
            header: ClusterDataEnvelopeHeader::new(0),
            data: Box::from(data),
        }
    }

    pub fn tombstone() -> Self {
        Self {
            header: ClusterDataEnvelopeHeader::new(1),
            data: Box::new([]),
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ClusterDataEnvelopeError> {
        let header = ClusterDataEnvelopeHeader::decode(bytes)?;
        let data = &bytes[DATA_ENVELOPE_HEADER_SIZE_BYTES..];

        Ok(Self {
            header,
            data: Box::from(data),
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut vec: Vec<u8> =
            Vec::with_capacity(DATA_ENVELOPE_HEADER_SIZE_BYTES + self.data.len());
        vec.extend_from_slice(&self.header.encode());
        vec.extend_from_slice(&self.data);

        vec
    }

    pub fn is_tombstone(&self) -> bool {
        self.header.is_tombstone()
    }
}

#[cfg(test)]
mod test {
    mod header {
        use crate::{
            droplet::transport_types::keys_internal_response::key_entry::RpcClusterDataEnvelopeHeader,
            envelope::{ClusterDataEnvelopeHeader, DATA_ENVELOPE_HEADER_SIZE_BYTES},
            error::ClusterDataEnvelopeError,
        };

        #[test]
        fn new() {
            let header = ClusterDataEnvelopeHeader::new(0);

            assert_eq!(header.is_tombstone, 0);
            assert!(ClusterDataEnvelopeHeader::get_timestamp() >= header.timestamp);

            let header = ClusterDataEnvelopeHeader::new(1);

            assert_eq!(header.is_tombstone, 1);
            assert!(ClusterDataEnvelopeHeader::get_timestamp() >= header.timestamp);
        }

        #[test]
        fn with_timestamp() {
            let timestamp = ClusterDataEnvelopeHeader::get_timestamp();
            let header = ClusterDataEnvelopeHeader::with_timestamp(0, timestamp);

            assert_eq!(header.is_tombstone, 0);
            assert_eq!(header.timestamp, timestamp);
        }

        #[test]
        fn encode() {
            let timestamp = ClusterDataEnvelopeHeader::get_timestamp();
            let header = ClusterDataEnvelopeHeader::with_timestamp(0, timestamp);

            let mut expected: Vec<u8> = Vec::with_capacity(DATA_ENVELOPE_HEADER_SIZE_BYTES);
            expected.extend_from_slice(&header.is_tombstone.to_be_bytes());
            expected.extend_from_slice(&header.timestamp.to_be_bytes());

            assert_eq!(header.encode().to_vec(), expected);
        }

        #[test]
        fn decode_err() {
            let header = ClusterDataEnvelopeHeader::new(0);

            assert!(matches!(
                ClusterDataEnvelopeHeader::decode(&header.encode()[..8]),
                Err(ClusterDataEnvelopeError::UndersizedEnvelopeHeader)
            ));
        }

        #[test]
        fn encode_decode_round_trip() {
            let timestamp = ClusterDataEnvelopeHeader::get_timestamp();
            let header = ClusterDataEnvelopeHeader::with_timestamp(0, timestamp);

            assert_eq!(
                header,
                ClusterDataEnvelopeHeader::decode(&header.encode()).unwrap()
            );
        }

        #[test]
        fn get_timestamp() {
            assert!(
                ClusterDataEnvelopeHeader::get_timestamp()
                    <= ClusterDataEnvelopeHeader::get_timestamp()
            );
        }

        #[test]
        fn to_rpc() {
            let h = ClusterDataEnvelopeHeader::new(0);
            assert_eq!(
                RpcClusterDataEnvelopeHeader::from(h.clone()),
                RpcClusterDataEnvelopeHeader {
                    is_tombstone: false,
                    timestamp: h.timestamp
                }
            );
            let h = ClusterDataEnvelopeHeader::new(1);
            assert_eq!(
                RpcClusterDataEnvelopeHeader::from(h.clone()),
                RpcClusterDataEnvelopeHeader {
                    is_tombstone: true,
                    timestamp: h.timestamp
                }
            );

            // Round trip
            assert_eq!(
                ClusterDataEnvelopeHeader::from(RpcClusterDataEnvelopeHeader::from(h.clone())),
                h
            );
        }
    }

    mod envelope {
        use crate::envelope::{ClusterDataEnvelope, ClusterDataEnvelopeHeader};

        #[test]
        fn new() {
            let envelope = ClusterDataEnvelope::new(&55u32.to_be_bytes());

            assert!((envelope.header.is_tombstone & 1) == 0);
            assert!(envelope.header.timestamp <= ClusterDataEnvelopeHeader::get_timestamp());
            assert_eq!(&*envelope.data, &55u32.to_be_bytes());
        }

        #[test]
        fn tombstone() {
            let envelope = ClusterDataEnvelope::tombstone();

            assert!((envelope.header.is_tombstone & 1) == 1);
            assert!(envelope.is_tombstone());
            assert!(envelope.header.timestamp <= ClusterDataEnvelopeHeader::get_timestamp());
            assert_eq!(&*envelope.data, &[]);
        }

        #[test]
        fn encode_decode_trip() {
            let envelope = ClusterDataEnvelope::new(&55u32.to_be_bytes());

            assert_eq!(
                envelope,
                ClusterDataEnvelope::decode(&envelope.encode()).unwrap()
            );
        }

        #[test]
        fn encode_decode_tombstone() {
            let envelope = ClusterDataEnvelope::tombstone();

            assert_eq!(
                envelope,
                ClusterDataEnvelope::decode(&envelope.encode()).unwrap()
            );
        }
    }
}
