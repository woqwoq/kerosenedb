use std::path::{Path, PathBuf};

use bitcask::db::KeyValueDatabase;
use hashring::HashRing;

const SHARD_SUBDIR_FORMAT: &str = "shard_";

pub struct ShardedDBCluster<DB: KeyValueDatabase> {
    shards: Vec<DB>,
    ring: HashRing<usize>,

    dir: PathBuf,
}

impl<DB: KeyValueDatabase> ShardedDBCluster<DB> {
    pub fn new(dir: &Path, options: DB::Options, n: usize) -> Result<Self, DB::Error> {
        let mut shards = Vec::new();
        let mut ring = HashRing::new();
        let root_base = dir.to_path_buf();

        for i in 0..n {
            let mut path = root_base.clone();
            path.push(format!("{SHARD_SUBDIR_FORMAT}{i}"));
            ring.add(i);
            shards.push(KeyValueDatabase::open(&path, options.clone()).unwrap());
        }

        Ok(Self {
            shards,
            ring,
            dir: dir.to_path_buf(),
        })
    }

    pub fn put(&mut self, k: String, v: String) -> Result<(), DB::Error> {
        if let Some(&db_id) = self.ring.get(&k) {
            let db = self.shards.get_mut(db_id);
            db.unwrap().put(k.as_bytes(), v.as_bytes()).unwrap();
        }

        Ok(())
    }

    pub fn get(&self, k: String) -> Result<Option<Box<[u8]>>, DB::Error> {
        if let Some(&db_id) = self.ring.get(&k) {
            let db = self.shards.get(db_id);
            return db.unwrap().get(k.as_bytes());
        }

        Ok(None)
    }
}
