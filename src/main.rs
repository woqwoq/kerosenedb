use std::path::PathBuf;

use bitcask::{
    BitcaskInstance,
    options::{BitcaskOptions, KB},
};
use nosql_db::{
    cluster::ShardedDBCluster,
    options::{ClusterOptions, ClusterQuorum},
};

fn main() {
    let dir = PathBuf::from("cluster");
    let options = ClusterOptions::default()
        .sharding_factor(3)
        .cluster_quorum(
            ClusterQuorum::default()
                .n_replicas(2)
                .w_quorum(1)
                .r_quorum(1),
        )
        .vnodes_per_shard(5)
        .node_options(
            BitcaskOptions::default()
                .datafile_max_size(bitcask::options::DatafileMaxSize::SoftCappedBytes(KB))
                .merge_dead_space_threshold_percent(80)
                .merge_dead_space_min_bytes(1),
        );

    let cluster: ShardedDBCluster<BitcaskInstance> = ShardedDBCluster::new(&dir, options).unwrap();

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
