use std::path::PathBuf;

use bitcask::BitcaskInstance;
use kerosenedb::{cluster::LocalCluster, options::ClusterOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = PathBuf::from("cluster");
    let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
    let cluster = LocalCluster::start(&dir, options.clone()).unwrap();

    println!("{:?}", cluster.running_addresses().await.unwrap());

    Ok(())
}
