use bitcask::KeyValueDatabase;

pub const DEFAULT_SHARDING_FACTOR: usize = 5;
pub const DEFAULT_REPLICATION_FACTOR: usize = 3;
pub const DEFAULT_VNODES_PER_SHARD: usize = 3;

pub struct ClusterOptions<DB: KeyValueDatabase> {
    pub sharding_factor: usize,
    pub replication_factor: usize,
    pub vnodes_per_shard: usize,
    pub node_options: DB::Options,
}

impl<DB: KeyValueDatabase> Default for ClusterOptions<DB> {
    fn default() -> Self {
        Self {
            sharding_factor: DEFAULT_SHARDING_FACTOR,
            replication_factor: DEFAULT_REPLICATION_FACTOR,
            vnodes_per_shard: DEFAULT_VNODES_PER_SHARD,
            node_options: DB::Options::default(),
        }
    }
}

impl<DB: KeyValueDatabase> ClusterOptions<DB> {
    pub fn sharding_factor(mut self, new: usize) -> Self {
        self.sharding_factor = new;
        self
    }

    pub fn replication_factor(mut self, new: usize) -> Self {
        self.replication_factor = new;
        self
    }

    pub fn vnodes_per_shard(mut self, new: usize) -> Self {
        self.vnodes_per_shard = new;
        self
    }

    pub fn node_options(mut self, new: DB::Options) -> Self {
        self.node_options = new;
        self
    }
}
