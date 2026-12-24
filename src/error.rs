use std::{array::TryFromSliceError, io::ErrorKind, net::AddrParseError};

use thiserror::Error;
use tonic::Status;

#[derive(Error, Debug)]
pub enum ClusterError {
    // Wrapped Errors
    #[error("unexpected failure of a droplet: {0}")]
    DropletError(#[from] DropletError),
    #[error("unexpected network error: {0}")]
    NetworkError(#[from] NetworkError),
}

// Coordinator-level errors
#[derive(Error, Debug)]
pub enum DropletError {
    #[error("unexpected failure of a storage engine: {0}")]
    EngineFailure(Status),
    #[error("unexpected error while starting a storage engine: {0}")]
    EngineStartupFailure(Status),
    #[error("an internal key digest MST needs a rehash")]
    MerkleTreeNeedsRehash,
    #[error("the consistent hash ring is not synchronized to the list of known Droplets")]
    RingNotSynchronized,
    #[error("quorum error: {0}")]
    QuorumError(QuorumError),
    #[error("failure of a node: {0}")]
    PeerError(Status),
    #[error("the cluster doesn't have any nodes")]
    EmptyCluster,
    #[error("unexpected error during a read-patch of an inconsistent node: {0}")]
    ReadPatchError(Status),

    // Wrapped Errors
    #[error("unexpected error while decoding/encoding the envelope: {0}")]
    ClusterDataEnvelopeError(#[from] ClusterDataEnvelopeError),
    #[error("invalid cluster options: {0}")]
    InvalidOptionError(#[from] InvalidOptionError),
    #[error("failed to decode and RPC wire message: {0}")]
    RpcDecodeError(#[from] RpcDecodeError),
}

#[derive(Error, Debug)]
pub enum NetworkError {
    #[error("failed to parse the socket address: {0}")]
    InvalidSocketAddressFormat(#[from] AddrParseError),
    #[error("requested address is out of the vector bounds")] // Not expected
    AddressOutOfBounds,
    #[error("unexpected error while performing network IO: {0}")]
    IO(ErrorKind),
    #[error("error converting shared bytes into an endpoint")]
    EndpointConversion(tonic::transport::Error),
}

#[derive(Error, Debug)]
pub enum QuorumError {
    #[error("a stated quorum hasn't been satisfied while performing a write operation: {0:?}")]
    WriteQuorumUnsatisfied(Vec<Status>),
    #[error("a stated quorum hasn't been satisfied while performing a read operation: {0:?}")]
    ReadQuorumUnsatisfied(Vec<Status>),
}

#[derive(Error, Debug)]
pub enum ClusterDataEnvelopeError {
    #[error("unexpected failure during a conversion of cluster data envelope: {0}")]
    Conversion(#[from] TryFromSliceError),
    #[error("unsufficient size of the data evenlope")]
    UndersizedEnvelopeHeader,
    #[error("unexpected error while decoding an RPC payload")]
    RpcDecodeError(#[from] RpcDecodeError),
}

#[derive(Error, Debug)]
pub enum InvalidOptionError {
    #[error("field {0} can't be set to zero.")]
    NonZeroField(String),
    #[error("field {0} can't be empty.")]
    NonEmptyField(String),
    #[error("field {0} has to be greater than {1}.")]
    GreaterThanField(String, String),
    #[error("field {0} has to be less than {1}.")]
    LessThanField(String, String),
}

#[derive(Error, Debug)]
pub enum RpcDecodeError {
    #[error("received an empty field '{0}' when converting between internal and RPC wire")]
    MissingField(String),
    #[error(
        "received an unexpected value '{0}' for field '{1}' when converting between internal and RPC wire"
    )]
    UnexpectedEnumValue(String, i32),
    #[error("failed to parse the socket address: {0}")]
    InvalidSocketAddressFormat(#[from] AddrParseError),
    #[error("failed to parse the field into a 128bit hash due to length mismatch")]
    UnexpectedHashLength,
}
