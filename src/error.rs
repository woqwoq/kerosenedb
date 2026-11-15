use std::{array::TryFromSliceError, fmt::Display, io::ErrorKind, net::AddrParseError};

use thiserror::Error;

#[derive(Error, Debug)]
pub enum ClusterError<E: Display> {
    #[error("unexpected error while starting a storage engine: {0}")]
    EngineStartupFailure(E),
    #[error("unexpected error while starting up a droplet: {0}")]
    DropletStartupFailure(E),
    #[error("the cluster doesn't have any nodes")]
    EmptyCluster,
    #[error("the hashring is not synchronized to the node vector")]
    RingNotSynchronized,
    #[error(
        "the shard count is not equal to what options declare. likely, one of the nodes is dead."
    )]
    InvalidShardCount,
    #[error("unexpected quorum error: {0}")]
    QuorumError(QuorumError<E>),
    #[error("unexpected error while decoding/encoding the envelope: {0}")]
    ClusterDataEnvelopeError(#[from] ClusterDataEnvelopeError),
    #[error("unexpected error during a read-patch of an inconsistent node: {0}")]
    ReadPatchError(E),
    #[error("unexpected network error: {0}")]
    NetworkError(#[from] NetworkError),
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
pub enum QuorumError<E: Display> {
    #[error("a stated quorum hasn't been satisfied while performing a write operation: {0:?}")]
    WriteQuorumUnsatisfied(Vec<E>),
    #[error("a stated quorum hasn't been satisfied while performing a read operation: {0:?}")]
    ReadQuorumUnsatisfied(Vec<E>),
}

#[derive(Error, Debug)]
pub enum ClusterDataEnvelopeError {
    #[error("unexpected failure during a conversion of cluster data envelope: {0}")]
    Conversion(#[from] TryFromSliceError),
    #[error("unsufficient size of the data evenlope")]
    UndersizedEnvelopeHeader,
}
