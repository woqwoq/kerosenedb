use std::path::{Path, PathBuf};

use bitcask::db::KeyValueDatabase;

use crate::{
    error::{ClusterError, QuorumError},
    options::ClusterOptions,
    ring::{HashRing, HashRingDefaultBuildHasher},
};

const SHARD_SUBDIR_FORMAT: &str = "shard_";
pub const DEFAULT_SHARD_FACTOR: usize = 3;

pub struct ShardedDBCluster<DB: KeyValueDatabase> {
    shards: Vec<DB>,
    ring: HashRing<usize>,
    dir: PathBuf,
    options: ClusterOptions<DB>,
}

impl<DB: KeyValueDatabase> ShardedDBCluster<DB> {
    pub fn new(dir: &Path, options: ClusterOptions<DB>) -> Result<Self, ClusterError<DB::Error>> {
        let root_base = dir.to_path_buf();
        let mut shards = Vec::with_capacity(options.sharding_factor);
        let mut ring = HashRing::new(
            HashRingDefaultBuildHasher::default(),
            options.vnodes_per_shard,
        );

        for i in 0..options.sharding_factor {
            let mut path = root_base.clone();
            path.push(format!("{SHARD_SUBDIR_FORMAT}{i}"));

            ring.add_node(i);
            shards.push(
                KeyValueDatabase::open(&path, options.node_options.clone())
                    .map_err(ClusterError::NodeFailure)?,
            );
        }

        Ok(Self {
            shards,
            ring,
            dir: dir.to_path_buf(),
            options,
        })
    }

    pub fn put(&self, k: &[u8], v: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        let db_id = *self.ring.get_node(&k).ok_or(ClusterError::EmptyCluster)?;

        let db = self
            .shards
            .get(db_id)
            .ok_or(ClusterError::RingNotSynchronized)?;

        db.put(k, v).map_err(ClusterError::NodeFailure)?;

        Ok(())
    }

    pub fn put_replicated(&self, k: &[u8], v: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        // Ask HashRing what nodes will house the new KV pair: First node as per the hashed key and
        // n clockwise-next replicas
        let db_ids = self
            .ring
            .get_node_replicated(&k, self.options.cluster_quorum.n_replicas)
            .ok_or(ClusterError::EmptyCluster)?;

        // Perform the operation for every node and count acks
        // TODO: add proper handling for a node that failed
        let mut failures: Vec<DB::Error> = Vec::new();
        for db_id in db_ids {
            let db = self
                .shards
                .get(db_id)
                .ok_or(ClusterError::RingNotSynchronized)?;

            match db.put(k, v) {
                Ok(()) => {}
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if self.options.cluster_quorum.n_replicas - failures.len()
            >= self.options.cluster_quorum.w_quorum
        {
            return Ok(());
        }

        Err(ClusterError::QuorumError(
            QuorumError::WriteQuorumUnsatisfied,
        ))
    }

    // TODO: Return None instead of Error?
    pub fn get(&self, k: &[u8]) -> Result<Option<Box<[u8]>>, ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        let db_id = *self.ring.get_node(&k).ok_or(ClusterError::EmptyCluster)?;

        let db = self
            .shards
            .get(db_id)
            .ok_or(ClusterError::RingNotSynchronized)?;

        db.get(k).map_err(ClusterError::NodeFailure)
    }
}

#[cfg(test)]
mod test {
    use bitcask::BitcaskInstance;

    use crate::{
        cluster::ShardedDBCluster,
        error::ClusterError,
        options::{ClusterOptions, DEFAULT_SHARDING_FACTOR, DEFAULT_VNODES_PER_SHARD},
    };

    #[test]
    fn new() {
        let dir = tempfile::tempdir().unwrap();
        let options = ClusterOptions::default();
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        assert_eq!(
            cluster.ring.len(),
            DEFAULT_SHARDING_FACTOR * DEFAULT_VNODES_PER_SHARD
        );
        assert_eq!(cluster.shards.len(), DEFAULT_SHARDING_FACTOR);
        assert_eq!(&cluster.dir, dir.path());
    }

    #[test]
    fn get_put_err_on_empty() {
        let dir = tempfile::tempdir().unwrap();
        let options = ClusterOptions::default().sharding_factor(0);
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        assert!(matches!(
            cluster.put(b"1", b"1"),
            Err(ClusterError::EmptyCluster)
        ));

        assert!(matches!(cluster.get(b"1"), Err(ClusterError::EmptyCluster)));
    }

    #[test]
    fn get_put_err_on_unsync() {
        let dir = tempfile::tempdir().unwrap();
        let options = ClusterOptions::default();
        let mut cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        // Remove second shard to ensure unsync between the hashring state and the actual nodes stored
        cluster.shards.remove(2);

        assert!(matches!(
            cluster.put(b"3", b"3"),
            Err(ClusterError::RingNotSynchronized)
        ));

        assert!(matches!(
            cluster.get(b"3"),
            Err(ClusterError::RingNotSynchronized)
        ));
    }

    #[test]
    fn get_put_ok() {
        let dir = tempfile::tempdir().unwrap();
        let options = ClusterOptions::default();
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        for i in 0..10000u32 {
            assert!(
                cluster
                    .put(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                    .is_ok()
            );
        }

        for i in 0..10000u32 {
            assert_eq!(
                cluster.get(format!("{i}").as_bytes()).unwrap(),
                Some(Box::from(format!("{i}").as_bytes())),
            );
        }
    }
}
