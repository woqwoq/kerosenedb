use std::path::{Path, PathBuf};

use bitcask::db::KeyValueDatabase;

use crate::ring::HashRing;

const SHARD_SUBDIR_FORMAT: &str = "shard_";

pub struct ShardedBDCluster<BD: KeyValueDatabase> {
    shards: Vec<BD>,
    ring: HashRing<usize>,

    dir: PathBuf,
}

impl<BD: KeyValueDatabase> ShardedBDCluster<BD> {
    pub fn new(dir: &Path, options: BD::Options, n: usize) -> Result<Self, BD::Error> {
        let mut shards = Vec::new();
        let mut ring = HashRing::default();
        let root_base = dir.to_path_buf();

        for i in 0..n {
            let mut path = root_base.clone();
            path.push(format!("{SHARD_SUBDIR_FORMAT}{i}"));
            ring.add_node(i);
            shards.push(KeyValueDatabase::open(&path, options.clone()).unwrap());
        }

        Ok(Self {
            shards,
            ring,
            dir: dir.to_path_buf(),
        })
    }

    pub fn put(&mut self, k: String, v: String) -> Result<(), BD::Error> {
        if let Some(&db_id) = self.ring.get_node(&k) {
            let db = self.shards.get_mut(db_id);
            db.unwrap().put(k.as_bytes(), v.as_bytes()).unwrap();
        }

        Ok(())
    }

    pub fn get(&self, k: String) -> Result<Option<Box<[u8]>>, BD::Error> {
        if let Some(&db_id) = self.ring.get_node(&k) {
            let db = self.shards.get(db_id);
            return db.unwrap().get(k.as_bytes());
        }

        Ok(None)
    }
}
