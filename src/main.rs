use std::{net::SocketAddr, path::PathBuf};

use bitcask::{
    BitcaskInstance,
    options::{BitcaskOptions, KB},
};
use kerosenedb::{
    cluster::ShardedDBCluster,
    droplet::{
        Droplet,
        requests::{
            GetRequest, PutRequest, droplet_service_client::DropletServiceClient,
            droplet_service_server::DropletServiceServer,
        },
    },
    options::{ClusterOptions, ClusterQuorum},
};
use tonic::transport::Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let peers: Vec<SocketAddr> = vec![
        "[::1]:50051".parse().unwrap(),
        "[::1]:50052".parse().unwrap(),
    ];

    let server1 = tokio::spawn(async {
        let dir = PathBuf::from("cluster");
        let addr = "[::1]:50051".parse::<SocketAddr>().unwrap();
        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(1, &dir, ClusterOptions::default(), &addr, &peers).unwrap();

        println!("Droplet server listening on {addr}");

        Server::builder()
            .add_service(DropletServiceServer::new(droplet_server))
            .serve(addr)
            .await
            .unwrap();
    });
    std::thread::sleep(std::time::Duration::from_secs(2));

    let server2 = tokio::spawn(async {
        let dir = PathBuf::from("cluster");
        let addr = "[::1]:50052".parse::<SocketAddr>().unwrap();
        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(2, &dir, ClusterOptions::default(), &addr, &peers).unwrap();

        println!("Droplet server listening on {addr}");

        Server::builder()
            .add_service(DropletServiceServer::new(droplet_server))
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

        assert_eq!(
            response.into_inner().value.unwrap(),
            Vec::from(&i.to_be_bytes())
        );
    }

    server1.abort();
    server2.abort();

    Ok(())
}

fn demo() {
    let dir = PathBuf::from("cluster");
    let options = ClusterOptions::default()
        .sharding_factor(5)
        .cluster_quorum(
            ClusterQuorum::default()
                .n_replicas(3)
                .w_quorum(2)
                .r_quorum(2),
        )
        .vnodes_per_shard(5)
        .node_options(
            BitcaskOptions::default()
                .datafile_max_size(bitcask::options::DatafileMaxSize::SoftCappedBytes(20 * KB))
                .merge_dead_space_threshold_percent(80)
                .merge_dead_space_min_bytes(1),
        );

    let cluster: ShardedDBCluster<BitcaskInstance> = ShardedDBCluster::new(&dir, options).unwrap();

    for i in 0..10000u32 {
        cluster.put(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }

    for i in 0..10000u32 {
        assert_eq!(
            cluster.get(&i.to_be_bytes()).unwrap().unwrap(),
            Box::from(i.to_be_bytes()),
        );
    }
}
