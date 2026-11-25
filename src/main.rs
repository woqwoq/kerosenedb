use std::{path::PathBuf, time::Duration};

use bitcask::BitcaskInstance;
use kerosenedb::{
    cluster::LocalCluster,
    options::{
        ClusterHeartbeat, ClusterOptions, ClusterQuorum, HeartbeatFailAction, HeartbeatFrequency,
    },
};
use tokio::time;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = PathBuf::from("cluster");
    let options: ClusterOptions<BitcaskInstance> =
        ClusterOptions::default().sharding_factor(2).heartbeat(
            ClusterHeartbeat::default()
                .frequency(HeartbeatFrequency::EveryDuration(Duration::from_secs(5)))
                .fail_action(HeartbeatFailAction::Failfast),
        );

    let _cluster = LocalCluster::start(&dir, options.clone()).unwrap();

    time::sleep(time::Duration::from_secs(6)).await;

    Ok(())
}
