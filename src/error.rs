use thiserror::Error;

#[derive(Error, Debug)]
pub enum ClusterError<E> {
    #[error("unexpected underlying node instance failure: {0}")]
    NodeFailure(E),
    #[error("the cluster doesn't have any nodes")]
    EmptyCluster,
    #[error("the hashring is not synchronized to the node vector")]
    RingNotSynchronized,
}
