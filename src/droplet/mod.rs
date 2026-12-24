pub mod client;
pub mod coordinator;
pub mod rpc_utils; // TODO: Think of a better place to implement wire conversions
pub mod server;
pub mod topology;

pub mod transport_types {
    tonic::include_proto!("kerosenedb.droplet");
}
