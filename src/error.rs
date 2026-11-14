use std::{array::TryFromSliceError, error::Error, fmt::Display};

use thiserror::Error;
use tonic::Status;

#[derive(Error, Debug)]
pub enum ClusterError<E: Display> {
    #[error("unexpected underlying node instance failure: {0}")]
    NodeFailure(E),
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

    // Networking & gRPC
    #[error("error establishing connection to a peer: {0}")]
    ClientConnectionError(Box<dyn Error>),
    #[error("error while performing an operation on a peer node: {0}")]
    PeerOperationError(Status),
    #[error("a peer node hasn't answered a ping. it is likely unhealthy")]
    PeerNotHealthy(Status),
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

#[derive(Error, Debug)]
pub enum TransportError {
    #[error("error converting shared bytes into an endpoint")]
    EndpointConversion(tonic::transport::Error),
}
