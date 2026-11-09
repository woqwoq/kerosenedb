use std::array::TryFromSliceError;

use thiserror::Error;

#[derive(Error, Debug)]
pub enum ClusterError<E> {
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
    QuorumError(QuorumError),
    #[error("unexpected error while decoding/encoding the envelope: {0}")]
    ClusterDataEnvelopeError(#[from] ClusterDataEnvelopeError),
}

#[derive(Error, Debug)]
pub enum QuorumError {
    #[error("a stated quorum hasn't been satisfied while performing a write operation")]
    WriteQuorumUnsatisfied,
    #[error("a stated quorum hasn't been satisfied while performing a read operation")]
    ReadQuorumUnsatisfied,
}

#[derive(Error, Debug)]
pub enum ClusterDataEnvelopeError {
    #[error("unexpected failure during a conversion of cluster data envelope: {0}")]
    Conversion(#[from] TryFromSliceError),
    #[error("unsufficient size of the data evenlope")]
    UndersizedEnvelopeHeader,
}
