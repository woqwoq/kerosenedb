use std::{net::SocketAddr, path::PathBuf, time::Duration};

use bitcask::BitcaskInstance;
use kerosenedb::{
    droplet::coordinator::Droplet,
    options::{ClusterHeartbeat, ClusterOptions, HeartbeatFailAction, HeartbeatFrequency},
};
use tokio::time;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let dir = PathBuf::from("cluster");
    let options: ClusterOptions<BitcaskInstance> =
        ClusterOptions::default().sharding_factor(2).heartbeat(
            ClusterHeartbeat::default()
                .frequency(HeartbeatFrequency::EveryDuration(Duration::from_secs(1)))
                .fail_action(HeartbeatFailAction::Suspect)
                .startup_grace_pings(3)
                .max_pings_before_evict(0),
        );

    let peers: Vec<SocketAddr> = vec![
        "[::1]:50051".parse().unwrap(),
        "[::1]:50052".parse().unwrap(),
    ];

    let d1: Droplet<BitcaskInstance> = Droplet::new(
        1,
        &dir,
        options.clone(),
        &"[::1]:50051".parse().unwrap(),
        &peers,
    )
    .unwrap();
    let _a = d1.run();
    // let _cluster = LocalCluster::start(&dir, options.clone()).unwrap();

    time::sleep(time::Duration::from_secs(20)).await;

    Ok(())
}
