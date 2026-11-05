use std::path::{Path, PathBuf};

use bitcask::db::KeyValueDatabase;

use crate::{error::ClusterError, ring::HashRing};

const SHARD_SUBDIR_FORMAT: &str = "shard_";

pub struct ShardedDBCluster<DB: KeyValueDatabase> {
    shards: Vec<DB>,
    ring: HashRing<usize>,

    dir: PathBuf,
}

impl<DB: KeyValueDatabase> ShardedDBCluster<DB> {
    pub fn new(
        dir: &Path,
        options: DB::Options,
        n: usize,
    ) -> Result<Self, ClusterError<DB::Error>> {
        let mut shards = Vec::new();
        let mut ring = HashRing::default();
        let root_base = dir.to_path_buf();

        for i in 0..n {
            let mut path = root_base.clone();
            path.push(format!("{SHARD_SUBDIR_FORMAT}{i}"));
            ring.add_node(i);
            shards.push(
                KeyValueDatabase::open(&path, options.clone())
                    .map_err(ClusterError::NodeFailure)?,
            );
        }

        Ok(Self {
            shards,
            ring,
            dir: dir.to_path_buf(),
        })
    }

    pub fn put(&mut self, k: &[u8], v: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        let db_id = *self.ring.get_node(k).ok_or(ClusterError::EmptyCluster)?;

        let db = self
            .shards
            .get_mut(db_id)
            .ok_or(ClusterError::RingNotSynchronized)?;

        db.put(k, v).map_err(ClusterError::NodeFailure)?;

        Ok(())
    }

    // TODO: Return None instead of Error?
    pub fn get(&self, k: String) -> Result<Option<Box<[u8]>>, ClusterError<DB::Error>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        let db_id = *self.ring.get_node(&k).ok_or(ClusterError::EmptyCluster)?;

        let db = self
            .shards
            .get(db_id)
            .ok_or(ClusterError::RingNotSynchronized)?;

        db.get(k.as_bytes()).map_err(ClusterError::NodeFailure)
    }
}

#[cfg(test)]
mod test {
    use bitcask::{BitcaskInstance, options::BitcaskOptions};

    use crate::{cluster::ShardedDBCluster, ring::DEFAULT_VNODES_PER_NODE};

    #[test]
    fn new() {
        let dir = tempfile::tempdir().unwrap();
        let options = BitcaskOptions::default();
        let cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options, 3).unwrap();

        assert_eq!(cluster.ring.len(), 3 * DEFAULT_VNODES_PER_NODE);
        assert_eq!(cluster.shards.len(), 3);
        assert_eq!(&cluster.dir, dir.path());
    }

    #[test]
    fn put_err_on_empty() {
        let dir = tempfile::tempdir().unwrap();
        let options = BitcaskOptions::default();
        let mut cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options, 0).unwrap();

        assert!(cluster.put(b"1", b"1").is_err());
    }

    #[test]
    fn put_err_on_unsync() {
        let dir = tempfile::tempdir().unwrap();
        let options = BitcaskOptions::default();
        let mut cluster: ShardedDBCluster<BitcaskInstance> =
            ShardedDBCluster::new(dir.path(), options, 3).unwrap();

        cluster.shards.remove(2);
        assert!(cluster.put(b"3", b"3").is_err());
    }
}
