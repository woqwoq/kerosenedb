use std::{
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
};

use bitcask::db::KeyValueDatabase;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Server};

use crate::{
    droplet::{
        client::DropletServiceClientWrapper,
        coordinator::Droplet,
        transport_types::{
            droplet_internal_service_server::DropletInternalServiceServer,
            droplet_service_server::DropletServiceServer,
        },
    },
    envelope::ClusterDataEnvelope,
    error::{ClusterError, NetworkError, QuorumError},
    options::ClusterOptions,
    ring::{HashRing, HashRingDefaultBuildHasher},
};

pub const SHARD_SUBDIR_FORMAT: &str = "shard_";
pub const DEFAULT_SHARD_FACTOR: usize = 3;

pub struct LocalCluster<C = Channel> {
    dir: PathBuf,

    handles: Vec<JoinHandle<()>>,
    clients: Vec<DropletServiceClientWrapper<C>>,
}

impl LocalCluster {
    pub fn get_available_addresses(n: usize) -> Result<Vec<SocketAddr>, NetworkError> {
        let free_port: SocketAddr = "[::1]:0"
            .parse()
            .map_err(NetworkError::InvalidSocketAddressFormat)?;

        let mut available_addresses: Vec<SocketAddr> = Vec::new();
        for _ in 0..n {
            let listener = TcpListener::bind(free_port).map_err(|e| NetworkError::IO(e.kind()))?;
            available_addresses.push(
                listener
                    .local_addr()
                    .map_err(|e| NetworkError::IO(e.kind()))?,
            );
        }

        Ok(available_addresses)
    }
    pub fn start<DB>(
        dir: &Path,
        options: ClusterOptions<DB>,
    ) -> Result<Self, ClusterError<DB::Error>>
    where
        DB: KeyValueDatabase + Send + Sync + 'static,
        DB::Options: Send + Sync + 'static,
    {
        let root_base = dir.to_path_buf();
        let mut handles = Vec::with_capacity(options.sharding_factor);
        let mut clients = Vec::with_capacity(options.sharding_factor);

        let available_addresses = Self::get_available_addresses(options.sharding_factor)?;

        for i in 0..options.sharding_factor {
            let mut path = root_base.clone();
            path.push(format!("{SHARD_SUBDIR_FORMAT}{i}"));

            let addr = *available_addresses
                .get(i)
                .ok_or(NetworkError::AddressOutOfBounds)?;
            let peers = available_addresses.clone();
            let options_c = options.clone();
            let dir_c = dir.to_path_buf();

            let droplet_server = Droplet::new(i, &dir_c, options_c, &addr, &peers)?;

            handles.push(tokio::spawn(async move {
                Server::builder()
                    .add_service(DropletServiceServer::new(droplet_server.clone()))
                    .add_service(DropletInternalServiceServer::new(droplet_server))
                    .serve(addr)
                    .await
                    .unwrap();
            }));

            clients.push(DropletServiceClientWrapper::connect_lazy(
                available_addresses
                    .get(i)
                    .ok_or(NetworkError::AddressOutOfBounds)?,
            )?);
        }

        Ok(Self {
            dir: dir.to_path_buf(),
            handles,
            clients,
        })
    }
}

pub struct ShardedDBCluster<DB: KeyValueDatabase> {
    shards: Vec<DB>,
    ring: HashRing<usize>,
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
                    .map_err(ClusterError::EngineStartupFailure)?,
            );
        }

        Ok(Self {
            shards,
            ring,
            options,
        })
    }

    fn get_shards_for_key(&self, k: &[u8]) -> Result<Vec<usize>, ClusterError<DB::Error>> {
        self.ring
            .get_node_replicated(&k, self.options.cluster_quorum.n_replicas)
            .ok_or(ClusterError::EmptyCluster)
    }

    pub fn put(&self, k: &[u8], v: &[u8]) -> Result<(), ClusterError<DB::Error>> {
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
        // n clockwise-next replicas according to quorum
        let db_ids = self.get_shards_for_key(k)?;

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
                QuorumError::WriteQuorumUnsatisfied(failures),
            ));
        }

        Ok(())
    }

    // TODO: Clean up the read-repair
    pub fn get(&self, k: &[u8]) -> Result<Option<Box<[u8]>>, ClusterError<DB::Error>> {
        // TODO: Return None instead of Error?
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        // Ask HashRing what nodes house the given key: First node as per the hashed key and
        // n clockwise-next replicas according to quorum
        let db_ids = self.get_shards_for_key(k)?;

        // TODO: add proper handling for a node that failed
        let mut failures: Vec<DB::Error> = Vec::new();

        type ShardRetrievedData = (usize, Option<Box<[u8]>>);
        let mut retrieved: Vec<ShardRetrievedData> = Vec::new();

        // Perform the operation for every node and count acks
        for db_id in db_ids {
            let db = self
                .shards
                .get(db_id)
                .ok_or(ClusterError::RingNotSynchronized)?;

            match db.get(k) {
                Ok(v) => retrieved.push((db_id, v)),
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if retrieved.len() < self.options.cluster_quorum.r_quorum {
            return Err(ClusterError::QuorumError(
                QuorumError::ReadQuorumUnsatisfied(failures),
            ));
        }

        // We need to make sure the data from every node is consistent with each other, otherwise
        // we look at the timestamp from the envelope
        type ShardRetrievedEnvelope = (usize, ClusterDataEnvelope);
        let mut dbs_to_patch: Vec<usize> = Vec::new();
        let mut somes: Vec<ShardRetrievedEnvelope> = Vec::new();
        for (db_id, bytes) in retrieved.into_iter() {
            match bytes {
                Some(bytes) => match ClusterDataEnvelope::decode(&bytes) {
                    Ok(envelope) => somes.push((db_id, envelope)),
                    Err(e) => panic!("{e}"), // TODO: Handle this error
                },
                None => dbs_to_patch.push(db_id), // When entry is not found, we assume the shard is inconsistent. When at least one Some is found, we verify and perform read-repair
            }
        }

        // Get the entry with the freshest timestamp
        // Somes will contain either a real value or the fact the the entry has been deleted (tombstone), so
        // looking at the timestamp alone is sufficient to find the freshest entry
        if let Some((_, newest)) = somes.iter().max_by_key(|(_, data)| data.header.timestamp) {
            // TODO: Perform a patch write to nodes that are inconsistent with the freshest data
            let outdated: Vec<usize> = somes
                .iter()
                .filter(|(_, envelope)| newest.header.timestamp > envelope.header.timestamp)
                .map(|(db_id, _)| *db_id)
                .collect();
            dbs_to_patch.extend_from_slice(&outdated); // Shards that returned None and shards that
            // have outdated data

            // Best effor read-repair
            let _ = self.patch_inconsistent_shards(&dbs_to_patch, k, newest);

            // If we see a concrete tombstone, we know for a fact the entry is gone
            if newest.is_tombstone() {
                return Ok(None);
            }

            return Ok(Some(newest.data.to_owned()));
        }

        // At this point we know for a fact that there has been no write of this entry, so we return none
        Ok(None)
    }

    pub fn remove(&self, k: &[u8]) -> Result<(), ClusterError<DB::Error>> {
        self.put_envelope(k, ClusterDataEnvelope::tombstone())
    }

    fn patch_inconsistent_shards(
        &self,
        dbs_to_patch: &[usize],
        k: &[u8],
        newest: &ClusterDataEnvelope,
    ) -> Result<(), ClusterError<DB::Error>> {
        for db_to_patch in dbs_to_patch {
            let Some(db) = self.shards.get(*db_to_patch) else {
                continue;
            };

            let _ = db
                .put(k, &newest.encode())
                .map_err(ClusterError::ReadPatchError);
        }
        Ok(())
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
    mod in_process_cluster {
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
                        .put(format!("{i}").as_bytes(), format!("{i}").as_bytes())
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
                        .put(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                        .is_ok()
                );
            }

            // Make sure every node succeeds the read
            for i in 0..10000u32 {
                assert_eq!(
                    cluster.get(format!("{i}").as_bytes()).unwrap(),
                    Some(Box::from(format!("{i}").as_bytes()))
                );
            }
        }

        #[test]
        fn get_replicated_missing() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster: ShardedDBCluster<BitcaskInstance> =
                ShardedDBCluster::new(dir.path(), options).unwrap();

            // Make sure when an engine returns None, we handle it properly
            assert!(cluster.get(b"1").unwrap().is_none());

            // Add an entry
            assert!(cluster.put(b"1", b"1").is_ok());

            // Remove an entry (add a tombstone envelope)
            assert!(cluster.remove(b"1").is_ok());
            // Make sure tombstone envelope is handled
            assert!(cluster.get(b"1").unwrap().is_none());
        }

        #[test]
        fn get_replicated_inconsistent_is_repaired() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster: ShardedDBCluster<BitcaskInstance> =
                ShardedDBCluster::new(dir.path(), options).unwrap();

            // Fill cluster with data
            assert!(cluster.put(b"1", b"1").is_ok());

            // Find all of the shards that house the entry
            let shards: Vec<&BitcaskInstance> = cluster
                .shards
                .iter()
                .filter(|shard| shard.contains(b"1"))
                .collect();

            // Put a fresher entry into first shard
            let mut mod_iter = shards.iter();
            assert!(
                mod_iter
                    .next()
                    .unwrap()
                    .put(b"1", &ClusterDataEnvelope::new(b"2").encode())
                    .is_ok()
            );
            // Completely remove the entry so that engine returns None
            assert!(mod_iter.next().unwrap().remove(b"1").is_ok());

            // Cluster-wide read should now return the value with the freshest timestamp and repair
            // inconsistent nodes
            assert_eq!(&*cluster.get(b"1").unwrap().unwrap(), b"2");

            // Make sure all other nodes have been repaired
            shards.iter().for_each(|shard| {
                assert_eq!(
                    &*ClusterDataEnvelope::decode(&shard.get(b"1").unwrap().unwrap())
                        .unwrap()
                        .data,
                    b"2"
                );
            });

            // Simulate a cluster-wide removal
            assert!(
                shards
                    .first()
                    .unwrap()
                    .put(b"1", &ClusterDataEnvelope::tombstone().encode())
                    .is_ok()
            );

            // Cluster-wide read should now return the value with the freshest timestamp and repair
            // inconsistent nodes
            assert!(cluster.get(b"1").unwrap().is_none());

            // Make sure all other nodes have been repaired
            shards.iter().for_each(|shard| {
                assert!(
                    ClusterDataEnvelope::decode(&shard.get(b"1").unwrap().unwrap())
                        .unwrap()
                        .is_tombstone()
                );
            });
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
                        .put(format!("{i}").as_bytes(), format!("{i}").as_bytes())
                        .is_ok()
                );
            }

            for i in 0..5000u32 {
                assert!(cluster.remove(format!("{i}").as_bytes()).is_ok());

                assert!(cluster.get(format!("{i}").as_bytes()).unwrap().is_none(),);
            }
        }
    }

    mod distributed_cluster {
        use bitcask::BitcaskInstance;

        use crate::{
            cluster::{LocalCluster, SHARD_SUBDIR_FORMAT},
            options::ClusterOptions,
        };

        #[tokio::test]
        pub async fn start() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone());

            assert!(cluster.is_ok());
            let Ok(cluster) = cluster else { panic!() };

            // Verify all nodes are responsive
            for client in cluster.clients {
                assert!(client.ping().await.is_ok());
            }

            // Verify the folder structure is correct
            (0..options.sharding_factor).for_each(|id| {
                let mut dir = dir.path().to_path_buf();
                dir.push(format!("{SHARD_SUBDIR_FORMAT}{id}"));
                assert!(std::fs::exists(dir).unwrap());
            });
        }

        #[tokio::test]
        pub async fn killed_node_fails_ping() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            cluster.handles.get_mut(0).unwrap().abort();
            assert!(cluster.clients.get_mut(0).unwrap().ping().await.is_err());
        }
    }
}
