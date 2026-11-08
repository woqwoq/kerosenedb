use bitcask::KeyValueDatabase;

pub const DEFAULT_SHARDING_FACTOR: usize = 5;
pub const DEFAULT_REPLICATION_FACTOR: usize = 3;
pub const DEFAULT_VNODES_PER_SHARD: usize = 3;

#[derive(Clone)]
pub struct ClusterQuorum {
    pub n_replicas: usize,
    pub w_quorum: usize,
    pub r_quorum: usize,
}

impl Default for ClusterQuorum {
    fn default() -> Self {
        Self {
            n_replicas: DEFAULT_REPLICATION_FACTOR,
            w_quorum: (DEFAULT_REPLICATION_FACTOR / 2) + 1,
            r_quorum: (DEFAULT_REPLICATION_FACTOR / 2) + 1,
        }
    }
}

impl ClusterQuorum {
    pub fn n_replicas(mut self, new: usize) -> Self {
        self.n_replicas = new;
        self
    }

    pub fn w_quorum(mut self, new: usize) -> Self {
        self.w_quorum = new;
        self
    }

    pub fn r_quorum(mut self, new: usize) -> Self {
        self.r_quorum = new;
        self
    }
}

pub struct ClusterOptions<DB: KeyValueDatabase> {
    pub sharding_factor: usize,
    pub vnodes_per_shard: usize,
    pub cluster_quorum: ClusterQuorum,
    pub node_options: DB::Options,
}

impl<DB: KeyValueDatabase> Default for ClusterOptions<DB> {
    fn default() -> Self {
        Self {
            sharding_factor: DEFAULT_SHARDING_FACTOR,
            cluster_quorum: ClusterQuorum::default(),
            vnodes_per_shard: DEFAULT_VNODES_PER_SHARD,
            node_options: DB::Options::default(),
        }
    }
}

impl<DB: KeyValueDatabase> Clone for ClusterOptions<DB> {
    fn clone(&self) -> Self {
        Self {
            sharding_factor: self.sharding_factor,
            vnodes_per_shard: self.vnodes_per_shard,
            cluster_quorum: self.cluster_quorum.clone(),
            node_options: self.node_options.clone(),
        }
    }
}

impl<DB: KeyValueDatabase> ClusterOptions<DB> {
    pub fn sharding_factor(mut self, new: usize) -> Self {
        self.sharding_factor = new;
        self
    }

    pub fn cluster_quorum(mut self, new: ClusterQuorum) -> Self {
        self.cluster_quorum = new;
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
