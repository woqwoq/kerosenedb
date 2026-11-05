use thiserror::Error;

#[derive(Error, Debug)]
pub enum ClusterError<E> {
    #[error("unexpected underlying node instance failure: {0}")]
    NodeFailure(E),
}
