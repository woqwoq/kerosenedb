use std::path::{Path, PathBuf};

use bitcask::db::KeyValueDatabase;

use crate::{
    envelope::ClusterDataEnvelope,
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

    // TODO: Return None instead of Error?
    #[deprecated]
    pub fn get(&self, k: &[u8]) -> Result<Option<Box<[u8]>>, ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        let db_id = *self.ring.get_node(&k).ok_or(ClusterError::EmptyCluster)?;

        let db = self
            .shards
            .get(db_id)
            .ok_or(ClusterError::RingNotSynchronized)?;

        let read = db.get(k).map_err(ClusterError::NodeFailure)?;

        if let Some(bytes) = read {
            return Ok(Some(ClusterDataEnvelope::decode(&bytes)?.data));
        }

        Ok(None)
    }

    #[deprecated]
    pub fn put(&self, k: &[u8], v: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        let db_id = *self.ring.get_node(&k).ok_or(ClusterError::EmptyCluster)?;

        let v = ClusterDataEnvelope::new(v);

        let db = self
            .shards
            .get(db_id)
            .ok_or(ClusterError::RingNotSynchronized)?;

        db.put(k, &v.encode()).map_err(ClusterError::NodeFailure)?;

        Ok(())
    }

    pub fn put_replicated(&self, k: &[u8], v: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        self.put_envelope(k, ClusterDataEnvelope::new(v))
    }

    fn put_envelope(
        &self,
        k: &[u8],
        v: ClusterDataEnvelope,
    ) -> Result<(), ClusterError<DB::Error>> {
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
        let mut acks = 0usize;
        for db_id in db_ids {
            let db = self
                .shards
                .get(db_id)
                .ok_or(ClusterError::RingNotSynchronized)?;

            match db.put(k, &v.encode()) {
                Ok(()) => acks += 1,
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if acks < self.options.cluster_quorum.w_quorum {
            return Err(ClusterError::QuorumError(
                QuorumError::WriteQuorumUnsatisfied,
            ));
        }

        Ok(())
    }

    // TODO: Return None instead of Error?
    pub fn get_replicated(&self, k: &[u8]) -> Result<Option<Box<[u8]>>, ClusterError<DB::Error>> {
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
        let mut retrieved: Vec<Option<Box<[u8]>>> = Vec::new();

        for db_id in db_ids {
            let db = self
                .shards
                .get(db_id)
                .ok_or(ClusterError::RingNotSynchronized)?;

            match db.get(k) {
                Ok(v) => retrieved.push(v),
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if retrieved.len() < self.options.cluster_quorum.r_quorum {
            return Err(ClusterError::QuorumError(
                QuorumError::ReadQuorumUnsatisfied,
            ));
        }

        // We need to make sure the data from every node is consistent with each other, otherwise
        // we look at the timestamp from the envelope
        // TODO: Handle errors
        let somes: Vec<ClusterDataEnvelope> = retrieved
            .into_iter()
            .flatten()
            .map(|bytes| match ClusterDataEnvelope::decode(&bytes) {
                Ok(envelope) => envelope,
                Err(e) => panic!("{e}"),
            })
            .collect();

        // Get the entry with the freshest timestamp
        // Somes will contain either a real value or the fact the the entry has been deleted, so
        // looking at the timestamp alone should be sufficient
        if let Some(newest) = somes.into_iter().max_by_key(|data| data.header.timestamp) {
            // If we see a concrete tombstone, we know for a fact the entry is gone
            if newest.is_tombstone() {
                return Ok(None);
            }

            // TODO: Perform a patch write to nodes that are inconsistent with the freshest data

            return Ok(Some(newest.data));
        }

        // At this point we know for a fact that there has been no write of this entry, so we return
        // none
        Ok(None)
    }

    pub fn remove_replicated(&self, k: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        self.put_envelope(k, ClusterDataEnvelope::tombstone())
    }

    // Run this every n seconds/every operation/make option for this??
    fn verify_cluster_healthy(&self) -> Result<(), ClusterError<DB::Error>> {
        if self.options.sharding_factor != self.ring.len() / self.options.vnodes_per_shard {
            return Err(ClusterError::RingNotSynchronized);
        }

        if self.options.sharding_factor != self.shards.len() {
            return Err(ClusterError::InvalidShardCount);
        }

        // Ping every shard and see if we get a response
        // Temporary placeholder, to be removed when transport layer is added
        self.shards.iter().map(|s| s.len()).sum::<usize>();

        Ok(())
    }
}

#[cfg(test)]
mod test {
    use bitcask::{BitcaskInstance, KeyValueDatabase};

    use crate::{
        cluster::ShardedDBCluster,
        envelope::ClusterDataEnvelope,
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
            cluster.put_replicated(b"1", b"1"),
            Err(ClusterError::EmptyCluster)
        ));

        assert!(matches!(
            cluster.get_replicated(b"1"),
            Err(ClusterError::EmptyCluster)
        ));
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
            cluster.put_replicated(b"3", b"3"),
            Err(ClusterError::RingNotSynchronized)
        ));

        assert!(matches!(
            cluster.get_replicated(b"3"),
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
                    .put_replicated(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                    .is_ok()
            );
        }

        for i in 0..10000u32 {
            assert_eq!(
                cluster.get_replicated(format!("{i}").as_bytes()).unwrap(),
                Some(Box::from(format!("{i}").as_bytes())),
            );
        }
    }

    #[test]
    fn put_replicated() {
        let dir = tempfile::tempdir().unwrap();
        let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
        let w_quorum = options.cluster_quorum.w_quorum;
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        for i in 0..10000u32 {
            assert!(
                cluster
                    .put_replicated(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                    .is_ok()
            );
        }

        // Make sure at least w_quorum nodes contain every value
        for i in 0..10000u32 {
            assert!(
                cluster
                    .shards
                    .iter()
                    .map(|s| s.contains(format!("{i}").as_bytes()))
                    .filter(|v| *v)
                    .count()
                    >= w_quorum
            );
        }

        let n: usize = cluster.shards.iter().map(|shard| shard.len()).sum();
        assert!(n >= 10000 * w_quorum);
    }

    #[test]
    fn get_replicated() {
        let dir = tempfile::tempdir().unwrap();
        let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        for i in 0..10000u32 {
            assert!(
                cluster
                    .put_replicated(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                    .is_ok()
            );
        }

        // Make sure every node succeeds the read
        for i in 0..10000u32 {
            assert_eq!(
                cluster.get_replicated(format!("{i}").as_bytes()).unwrap(),
                Some(Box::from(format!("{i}").as_bytes()))
            );
        }
    }

    #[test]
    fn get_replicated_inconsistent() {
        let dir = tempfile::tempdir().unwrap();
        let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        // Fill cluster with data
        assert!(cluster.put_replicated(b"1", b"1").is_ok());

        // Find one of the shards that house the entry
        let shard = cluster
            .shards
            .iter()
            .find(|shard| shard.contains(b"1"))
            .unwrap();

        // Put a fresher entry into that shard
        assert!(
            shard
                .put(b"1", &ClusterDataEnvelope::new(b"2").encode())
                .is_ok()
        );

        // Cluster-wide read should now return the value with the freshest timestamp
        assert_eq!(&*cluster.get_replicated(b"1").unwrap().unwrap(), b"2");
    }

    #[test]
    fn remove_replicated() {
        let dir = tempfile::tempdir().unwrap();
        let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options).unwrap();

        for i in 0..10000u32 {
            assert!(
                cluster
                    .put_replicated(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                    .is_ok()
            );
        }

        for i in 0..5000u32 {
            assert!(cluster.remove_replicated(format!("{i}").as_bytes()).is_ok());

            assert!(
                cluster
                    .get_replicated(format!("{i}").as_bytes())
                    .unwrap()
                    .is_none(),
            );
        }
    }
}
