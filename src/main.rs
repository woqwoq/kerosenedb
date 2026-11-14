use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use bitcask::BitcaskInstance;
use kerosenedb::{
    droplet::{
        Droplet,
        requests::{
            GetRequest, PutRequest, droplet_internal_service_server::DropletInternalServiceServer,
            droplet_service_client::DropletServiceClient,
            droplet_service_server::DropletServiceServer,
        },
    },
    options::{ClusterOptions, ClusterQuorum},
};
use tonic::transport::Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let peers: Arc<Vec<SocketAddr>> = Arc::new(vec![
        "[::1]:50051".parse().unwrap(),
        "[::1]:50052".parse().unwrap(),
    ]);

    let options: ClusterOptions<BitcaskInstance> =
        ClusterOptions::default().sharding_factor(2).cluster_quorum(
            ClusterQuorum::default()
                .n_replicas(2)
                .w_quorum(2)
                .r_quorum(2),
        );

    let s1p = peers.clone();
    let s2p = peers.clone();

    let s1o = options.clone();
    let s2o = options.clone();

    let server1 = tokio::spawn(async move {
        let dir = PathBuf::from("cluster");
        let addr = "[::1]:50051".parse::<SocketAddr>().unwrap();
        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(1, &dir, s1o, &addr, &s1p).unwrap();

        println!("Droplet server listening on {addr}");

        Server::builder()
            .add_service(DropletServiceServer::new(droplet_server.clone()))
            .add_service(DropletInternalServiceServer::new(droplet_server))
            .serve(addr)
            .await
            .unwrap();
    });
    std::thread::sleep(std::time::Duration::from_secs(2));

    let server2 = tokio::spawn(async move {
        let dir = PathBuf::from("cluster");
        let addr = "[::1]:50052".parse::<SocketAddr>().unwrap();
        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(2, &dir, s2o, &addr, &s2p).unwrap();

        println!("Droplet server listening on {addr}");

        Server::builder()
            .add_service(DropletServiceServer::new(droplet_server.clone()))
            .add_service(DropletInternalServiceServer::new(droplet_server))
            .serve(addr)
            .await
            .unwrap();
    });

    std::thread::sleep(std::time::Duration::from_secs(2));

    let mut client = DropletServiceClient::connect("http://[::1]:50051").await?;

    for i in 0..1000u32 {
        let request = tonic::Request::new(PutRequest {
            key: Vec::from(&i.to_be_bytes()),
            value: Vec::from(&i.to_be_bytes()),
        });

        let response = client.put(request).await?;

        assert_eq!(response.metadata().get("grpc-status").unwrap(), "0");
    }

    for i in 0..1000u32 {
        let request = tonic::Request::new(GetRequest {
            key: Vec::from(&i.to_be_bytes()),
        });

        let response = client.get(request).await?;

        assert_eq!(response.metadata().get("grpc-status").unwrap(), "0");
        assert_eq!(
            response.into_inner().value.unwrap(),
            Vec::from(&i.to_be_bytes())
        );
    }

    server1.abort();
    server2.abort();

    Ok(())
}
