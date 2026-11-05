use std::path::PathBuf;

use bitcask::{BitcaskInstance, options::BitcaskOptions};
use nosql_db::cluster::{DEFAULT_SHARD_FACTOR, ShardedDBCluster};

fn main() {
    let dir = PathBuf::from("cluster");
    let options = BitcaskOptions::default();

    let mut cluster: ShardedDBCluster<BitcaskInstance> =
        ShardedDBCluster::new(&dir, options, DEFAULT_SHARD_FACTOR).unwrap();

    for i in 0..10000u32 {
        cluster
            .put(format!("{i}").as_bytes(), format!("{i}").as_bytes())
            .unwrap();
    }

    for i in 0..10000u32 {
        assert_eq!(
            cluster.get(format!("{i}").as_bytes()).unwrap().unwrap(),
            Box::from(format!("{i}").as_bytes()),
        );
    }
}
