use std::path::PathBuf;

use bitcask::{BitcaskInstance, options::BitcaskOptions};
use nosql_db::cluster::ShardedDBCluster;

fn main() {
    let dir = PathBuf::from("cluster");
    let options = BitcaskOptions::default();

    let mut cluster: ShardedDBCluster<BitcaskInstance> =
        ShardedDBCluster::new(&dir, options, 5).unwrap();

    for i in 0..10000u32 {
        cluster.put(format!("{i}"), format!("{i}")).unwrap();
    }

    for i in 0..10000u32 {
        assert_eq!(
            cluster.get(format!("{i}")).unwrap().unwrap(),
            Box::from(format!("{i}").as_bytes()),
        );
    }
}
