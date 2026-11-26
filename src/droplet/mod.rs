pub mod client;
pub mod coordinator;
pub mod server;
pub mod topology;

pub mod transport_types {
    tonic::include_proto!("kerosenedb.droplet");
}
