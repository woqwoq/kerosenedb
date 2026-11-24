use std::path::PathBuf;

use bitcask::BitcaskInstance;
use kerosenedb::{cluster::LocalCluster, options::ClusterOptions};
use tokio::time;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = PathBuf::from("cluster");
    let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
    let cluster = LocalCluster::start(&dir, options.clone()).unwrap();

    time::sleep(time::Duration::from_secs(15)).await;
    Ok(())
}
