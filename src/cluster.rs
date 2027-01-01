use std::{
    collections::HashMap,
    net::{SocketAddr, TcpListener},
    path::Path,
};

use bitcask::db::KeyValueDatabase;
use tokio::{sync::watch::Sender, task::JoinHandle};
use tonic::transport::Channel;

use crate::{
    droplet::{
        client::DropletServiceClientWrapper, coordinator::Droplet, topology::ClusterTopology,
    },
    error::{ClusterError, DropletError, NetworkError},
    options::ClusterOptions,
};

pub const SHARD_SUBDIR_FORMAT: &str = "shard_";
pub const DEFAULT_SHARD_FACTOR: usize = 3;

pub struct LocalCluster<C = Channel> {
    handles: HashMap<SocketAddr, DropletHandle>, // Handles to background jobs serving the Droplets
    clients: HashMap<SocketAddr, DropletServiceClientWrapper<C>>, // Customer-facing clients for every Droplet node
}

pub struct DropletHandle {
    task: JoinHandle<()>,
    shutdown_handle: DropletShutdownHandle,
}

pub struct DropletShutdownHandle {
    inner: Sender<()>,
}

impl DropletShutdownHandle {
    pub fn new(tx: Sender<()>) -> Self {
        Self { inner: tx }
    }
}

impl Drop for DropletShutdownHandle {
    fn drop(&mut self) {
        let _ = self.inner.send(());
    }
}

impl DropletHandle {
    pub fn new(task: JoinHandle<()>, tx: Sender<()>) -> Self {
        Self {
            task,
            shutdown_handle: DropletShutdownHandle::new(tx),
        }
    }

    pub async fn shutdown(self) {
        drop(self.shutdown_handle);
        let _ = self.task.await;
    }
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

    pub fn start<DB>(dir: &Path, options: ClusterOptions<DB>) -> Result<Self, ClusterError>
    where
        DB: KeyValueDatabase + Send + Sync + 'static,
        DB::Options: Send + Sync + 'static,
    {
        let root_base = dir.to_path_buf();
        let mut handles = HashMap::with_capacity(options.sharding_factor);
        let mut clients = HashMap::with_capacity(options.sharding_factor);

        let peer_addresses = Self::get_available_addresses(options.sharding_factor)?;

        for i in 0..options.sharding_factor {
            let mut path = root_base.clone();
            path.push(format!("{SHARD_SUBDIR_FORMAT}{i}"));

            let addr = *peer_addresses
                .get(i)
                .ok_or(NetworkError::AddressOutOfBounds)?;
            let droplet_server = Droplet::new(i, dir, options.clone(), &addr, &peer_addresses)?;

            handles.insert(addr, droplet_server.run());

            clients.insert(
                addr,
                DropletServiceClientWrapper::connect_lazy(
                    peer_addresses
                        .get(i)
                        .ok_or(NetworkError::AddressOutOfBounds)?,
                )?,
            );
        }

        Ok(Self { handles, clients })
    }

    fn get_client(&self) -> Result<&DropletServiceClientWrapper, ClusterError> {
        Ok(self
            .clients
            .values()
            .next()
            .ok_or(DropletError::EmptyCluster)?)
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Box<[u8]>>, ClusterError> {
        self.get_client()?
            .get(key)
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), ClusterError> {
        self.get_client()?
            .put(key, value)
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn remove(&self, key: &[u8]) -> Result<(), ClusterError> {
        self.get_client()?
            .remove(key)
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn ping_all(&self) -> Result<(), Vec<ClusterError>> {
        let mut errs = Vec::new();
        for c in self.clients.values() {
            if let Err(e) = c.ping().await {
                println!("error during ping_all");
                errs.push(ClusterError::DropletError(DropletError::PeerError(e)));
            }
        }

        if errs.is_empty() {
            return Ok(());
        }

        Err(errs)
    }

    pub async fn topology(&self) -> Result<ClusterTopology, ClusterError> {
        self.get_client()?
            .topology()
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn contains(&self, key: &[u8]) -> Result<bool, ClusterError> {
        self.get_client()?
            .contains(key)
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn keys(&self) -> Result<Vec<Box<[u8]>>, ClusterError> {
        self.get_client()?
            .keys()
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn length(&self) -> Result<usize, ClusterError> {
        self.get_client()?
            .length()
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }

    pub async fn options<DB: KeyValueDatabase>(&self) -> Result<ClusterOptions<DB>, ClusterError> {
        self.get_client()?
            .options()
            .await
            .map_err(|e| ClusterError::DropletError(DropletError::PeerError(e)))
    }
}

#[cfg(test)]
mod test {
    mod distributed_cluster {

        use std::{
            collections::{HashMap, HashSet},
            error::Error,
            net::SocketAddr,
            time::Duration,
        };

        use bitcask::{BitcaskInstance, options::BitcaskOptions};

        use crate::{
            cluster::{DropletHandle, LocalCluster, SHARD_SUBDIR_FORMAT},
            droplet::{client::DropletInternalServiceClientWrapper, topology::ClusterTopology},
            envelope::{ClusterDataEnvelope, ClusterDataEnvelopeHeader},
            error::{ClusterError, DropletError},
            options::{
                AntiEntropyFailAction, ClusterAntiEntropy, ClusterHeartbeat, ClusterOptions,
                ClusterQuorum, Frequency, HeartbeatFailAction,
            },
        };

        async fn build_internal_clients_for_droplets(
            cluster: &LocalCluster,
        ) -> HashMap<SocketAddr, DropletInternalServiceClientWrapper> {
            let mut clients = HashMap::default();

            for addr in cluster.handles.keys() {
                clients.insert(
                    *addr,
                    DropletInternalServiceClientWrapper::connect_lazy(addr).unwrap(),
                );
            }

            clients
        }

        async fn produce_range_snapshot_for_cluster(
            cluster: &LocalCluster,
            start: usize,
            end: usize,
        ) -> HashMap<SocketAddr, HashSet<ClusterDataEnvelopeHeader>> {
            let mut snapshot: HashMap<SocketAddr, HashSet<ClusterDataEnvelopeHeader>> =
                HashMap::default();
            let clients = build_internal_clients_for_droplets(cluster).await;

            for i in (start as u32)..(end as u32) {
                for (addr, client) in clients.iter() {
                    if let Some(bytes) = client.get(&i.to_be_bytes()).await.unwrap() {
                        snapshot
                            .entry(*addr)
                            .and_modify(|s| {
                                s.insert(ClusterDataEnvelopeHeader::decode(&bytes).unwrap());
                            })
                            .or_default()
                            .insert(ClusterDataEnvelopeHeader::decode(&bytes).unwrap());
                    }
                }
            }

            snapshot
        }

        async fn put_assert_ok(cluster: &LocalCluster, start: usize, end: usize) {
            for i in (start as u32)..(end as u32) {
                assert!(
                    cluster
                        .put(&i.to_be_bytes(), &i.to_be_bytes())
                        .await
                        .is_ok()
                );
            }
        }

        async fn get_assert_some(cluster: &LocalCluster, start: usize, end: usize) {
            for i in (start as u32)..(end as u32) {
                assert_eq!(
                    cluster.get(&i.to_be_bytes()).await.unwrap().unwrap(),
                    Box::from(i.to_be_bytes())
                );
            }
        }

        async fn detach_replica_droplet_handles(
            cluster: &mut LocalCluster,
            key: &[u8],
        ) -> Vec<DropletHandle> {
            let mut relevant_droplets = Vec::new();
            let addrs = cluster.handles.keys().cloned().collect::<Vec<SocketAddr>>();

            for addr in addrs {
                if DropletInternalServiceClientWrapper::connect_lazy(&addr)
                    .unwrap()
                    .contains(key)
                    .await
                    .unwrap()
                {
                    relevant_droplets.push(cluster.handles.remove(&addr).unwrap());
                    cluster.clients.remove(&addr).unwrap();
                }
            }

            relevant_droplets
        }

        // Returns a tuple of (relevant, irrelevant) droplets
        async fn get_droplets_for_key(
            cluster: &mut LocalCluster,
            key: &[u8],
        ) -> (
            Vec<DropletInternalServiceClientWrapper>,
            Vec<DropletInternalServiceClientWrapper>,
        ) {
            let mut relevant_droplets = Vec::new();
            let mut irrelevant_droplets = Vec::new();

            let addrs = cluster.handles.keys().cloned().collect::<Vec<SocketAddr>>();

            for addr in addrs {
                let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();
                if client.contains(key).await.unwrap() {
                    relevant_droplets.push(client);
                } else {
                    irrelevant_droplets.push(client);
                }
            }

            (relevant_droplets, irrelevant_droplets)
        }

        fn topology_union_set(topology: &ClusterTopology) -> HashSet<SocketAddr> {
            let mut set = HashSet::new();

            for (src, view) in topology.iter() {
                set.insert(*src);
                if let Ok(view) = view {
                    view.iter().for_each(|addr| {
                        set.insert(*addr);
                    });
                }
            }

            set
        }

        #[tokio::test]
        async fn start() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone());

            assert!(cluster.is_ok());
            let Ok(cluster) = cluster else { panic!() };

            // Verify all nodes are responsive
            for client in cluster.clients.values() {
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
        pub async fn killed_node_fails_ping_no_prior_conn() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            let first = *cluster.handles.keys().next().unwrap();
            let handle = cluster.handles.remove(&first).unwrap();
            handle.shutdown().await;

            assert!(cluster.clients.get(&first).unwrap().ping().await.is_err());
        }

        #[tokio::test]
        async fn ping_all() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            // All nodes up - should respond
            assert!(cluster.ping_all().await.is_ok());

            // Kill a node
            let first = *cluster.handles.keys().next().unwrap();
            let handle = cluster.handles.remove(&first).unwrap();
            handle.shutdown().await;

            // Make sure a client is stil live
            assert_eq!(cluster.clients.len(), options.sharding_factor);

            // The killed node should fail a singular ping
            assert!(cluster.clients.get(&first).unwrap().ping().await.is_err());

            // One node doesn't repond - expect a failure
            assert_eq!(cluster.ping_all().await.unwrap_err().len(), 1);
        }

        #[tokio::test]
        async fn get_none_on_missing() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            for i in 0..10u32 {
                assert!(cluster.get(&i.to_be_bytes()).await.unwrap().is_none());
            }
        }

        #[tokio::test]
        async fn put_writes_at_most_n_replicas() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            put_assert_ok(&cluster, 0, 100).await;
        }

        #[tokio::test]
        async fn get_all_droplets_agree_on_reply() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            assert!(
                cluster
                    .put(&44u32.to_be_bytes(), &44u32.to_be_bytes())
                    .await
                    .is_ok()
            );

            for client in cluster.clients.values() {
                assert_eq!(
                    client.get(&44u32.to_be_bytes()).await.unwrap().unwrap(),
                    Box::from(44u32.to_be_bytes())
                );
            }
        }

        #[tokio::test]
        async fn get() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            let internal_clients = build_internal_clients_for_droplets(&cluster).await;

            // Every Droplet hasn't yet seen the entry, so the engine will return None, distributed
            // read should redirect this here
            assert!(cluster.get(&44u32.to_be_bytes()).await.unwrap().is_none());

            // Write 100 entries
            put_assert_ok(&cluster, 0, 100).await;

            // Make sure cluster succeeds the distributed read across all values
            get_assert_some(&cluster, 0, 100).await;

            // Make sure every node succeeds a direct internal read
            for i in 0..100u32 {
                let mut res = Vec::new();
                for client in internal_clients.values() {
                    res.push(client.get(&i.to_be_bytes()).await.unwrap());
                }

                assert_eq!(
                    res.iter().filter(|res| res.is_some()).count(),
                    options.quorum.n_replicas
                );
            }
        }

        #[tokio::test]
        async fn get_replicated_inconsistent_is_repaired() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            let internal_clients = build_internal_clients_for_droplets(&cluster).await;

            // Fill cluster with data
            assert!(cluster.put(b"1", b"1").await.is_ok());

            // Find all of the shards that house the entry
            let mut relevant_droplets: Vec<DropletInternalServiceClientWrapper> = Vec::new();
            for client in internal_clients.values() {
                if client.contains(b"1").await.unwrap() {
                    relevant_droplets.push(client.clone());
                }
            }

            // Completely remove the entry from the first droplet so that engine returns None
            let mut mod_iter = relevant_droplets.iter();
            assert!(
                mod_iter
                    .next()
                    .unwrap()
                    .put(b"1", &ClusterDataEnvelope::tombstone().encode())
                    .await
                    .is_ok()
            );

            // Put a fresher entry into second droplet
            assert!(
                mod_iter
                    .next()
                    .unwrap()
                    .put(b"1", &ClusterDataEnvelope::new(b"2").encode())
                    .await
                    .is_ok()
            );

            // Given Quorum(N, R, W) = (3, 2, 2)
            // At this point droplets store the following k:v pairs:
            // 1. None
            // 2. 1:2 (Freshest)
            // 3. 1:1 (Outdated)

            // Cluster-wide read should now return the value with the freshest timestamp and repair
            // inconsistent nodes due to quorum being satisfied and latest k:v pair being used as
            // the source of truth
            assert_eq!(&*cluster.get(b"1").await.unwrap().unwrap(), b"2");

            // Cluster-wide read will trigger repair of droplets 2 and 3, so we expect all replicas
            // to have 1:2 consistently
            for droplet in relevant_droplets.iter() {
                assert_eq!(
                    &*ClusterDataEnvelope::decode(&droplet.get(b"1").await.unwrap().unwrap())
                        .unwrap()
                        .data,
                    b"2"
                );
            }

            // Simulate a removal from the first droplet
            assert!(
                relevant_droplets
                    .first()
                    .unwrap()
                    .put(b"1", &ClusterDataEnvelope::tombstone().encode())
                    .await
                    .is_ok()
            );

            // Cluster-wide read should now return the value with the freshest timestamp and repair
            // inconsistent nodes
            assert!(cluster.get(b"1").await.unwrap().is_none());

            // Make sure all other nodes have been repaired
            for droplet in relevant_droplets {
                assert!(
                    ClusterDataEnvelope::decode(&droplet.get(b"1").await.unwrap().unwrap())
                        .unwrap()
                        .is_tombstone()
                );
            }
        }

        #[tokio::test]
        async fn remove() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            let internal_clients = build_internal_clients_for_droplets(&cluster).await;

            // Every Droplet hasn't yet seen the entry, so the engine will return None, distributed
            // read should redirect this here
            assert!(cluster.get(&44u32.to_be_bytes()).await.unwrap().is_none());

            // Remove an entry, so that a tombstone envelope is written
            assert!(cluster.remove(&44u32.to_be_bytes()).await.is_ok());
            assert!(cluster.get(&44u32.to_be_bytes()).await.unwrap().is_none());

            // Write 100 entries
            put_assert_ok(&cluster, 0, 100).await;

            // Remove first 50 entries and assert their absence cluster-wide
            for i in 0..50u32 {
                assert!(cluster.remove(&i.to_be_bytes()).await.is_ok());
                assert!(cluster.get(&i.to_be_bytes()).await.unwrap().is_none());

                // The replica nodes nodes that used to contain the value should now have the tombstone envelope only
                let mut p = 0;
                for client in internal_clients.values() {
                    if let Some(bytes) = client.get(&i.to_be_bytes()).await.unwrap() {
                        assert!(ClusterDataEnvelope::decode(&bytes).unwrap().is_tombstone());
                        p += 1;
                    }
                }
                assert_eq!(p, options.quorum.n_replicas);
            }

            // Remaining 50 should be present
            get_assert_some(&cluster, 50, 100).await;
        }

        #[tokio::test]
        async fn topology() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            assert!(cluster.topology().await.is_ok());

            // We should get an address per node requested, excluding the node, whose client we are
            // using.
            let topology = cluster.topology().await.unwrap();
            assert_eq!(topology.len(), options.sharding_factor);

            // Verify all Droplets are aware of every other
            for view in topology.values() {
                assert_eq!(view.clone().unwrap().len(), options.sharding_factor - 1);
            }

            // Make sure we can bind a client to the address and survive ping
            for addr in topology_union_set(&topology) {
                assert!(
                    DropletInternalServiceClientWrapper::connect_lazy(&addr)
                        .unwrap()
                        .ping()
                        .await
                        .is_ok()
                );
            }

            // Kill a node
            let killed = cluster.handles.keys().cloned().next().unwrap();
            cluster.handles.remove(&killed);
            cluster.clients.remove(&killed);

            // Topology should still be of 5 nodes, as no suspect model is enabled
            let topology = cluster.topology().await.unwrap();
            assert_eq!(topology.len(), options.sharding_factor);

            // 1 node will have an Err topology as it didn't repond because it was killed
            assert_eq!(
                topology
                    .iter()
                    .filter(|(addr, t)| t.is_err() && addr == &&killed)
                    .count(),
                1
            );
        }

        #[tokio::test]
        async fn contains() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            // The value is unknown to the engine
            assert!(!cluster.contains(&44u32.to_be_bytes()).await.unwrap());

            // Write 100 values and assert their presence across the cluster
            for i in 0..100u32 {
                assert!(
                    cluster
                        .put(&i.to_be_bytes(), &i.to_be_bytes())
                        .await
                        .is_ok()
                );
                assert!(cluster.contains(&i.to_be_bytes()).await.unwrap());
            }

            for i in 0..50u32 {
                assert!(cluster.remove(&i.to_be_bytes()).await.is_ok());
                assert!(!cluster.contains(&i.to_be_bytes()).await.unwrap());
            }
        }

        fn assert_error_must_contain<E: Error>(err: E, keywords: &[&str]) {
            let err = err.to_string();
            for keyword in keywords {
                assert!(err.contains(keyword));
            }
        }

        #[tokio::test]
        async fn startup_fail() {
            let dir = tempfile::tempdir().unwrap();
            // DatafileMaxSize has to be greater than 21 bytes
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default().node_options(
                BitcaskOptions::default()
                    .datafile_max_size(bitcask::options::DatafileMaxSize::SoftCappedBytes(0)),
            );

            // Invoke a validation failure during engine startup
            let Err(err) = LocalCluster::start(dir.path(), options.clone()) else {
                panic!("expected startup to fail");
            };

            assert!(matches!(
                err,
                crate::error::ClusterError::DropletError(DropletError::EngineStartupFailure(_))
            ));

            assert_error_must_contain(err, &["field datafile_max_size has to be greater than 21"]);
        }

        #[tokio::test]
        async fn put_and_remove_quorum_fail() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default().node_options(
                BitcaskOptions::default()
                    .datafile_max_size(bitcask::options::DatafileMaxSize::HardCappedBytes(22)),
            );
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            // Invoke an engine write failure due to written entry being larger than the allowed
            // datafile size
            let Err(err) = cluster.put(&1u32.to_be_bytes(), &1u32.to_be_bytes()).await else {
                panic!("expected error");
            };

            assert!(matches!(
                err,
                ClusterError::DropletError(DropletError::PeerError(_))
            ));
            assert_error_must_contain(
                err,
                &[
                    "quorum error",
                    "bitcask put failure",
                    // 21B header + 8B data + 9B envelope = 38B
                    "record of 38 bytes is larger than the maximum datafile size and cannot be written",
                ],
            );

            // Invoke an engine write failure due to written entry being larger than the allowed
            // datafile size
            let Err(err) = cluster.remove(&1u32.to_be_bytes()).await else {
                panic!("expected error");
            };

            assert!(matches!(
                err,
                ClusterError::DropletError(DropletError::PeerError(_))
            ));
            assert_error_must_contain(
                err,
                &[
                    "quorum error",
                    "bitcask put failure",
                    // 21B header + 4B Key + 9B envelope = 34B
                    "record of 34 bytes is larger than the maximum datafile size and cannot be written",
                ],
            );
        }

        #[tokio::test]
        async fn get_quorum_fail() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            // n replicas should now contain the entry
            assert!(
                cluster
                    .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                    .await
                    .is_ok()
            );

            // Find and detach replica handles/clients for this key
            let mut relevant_droplets =
                detach_replica_droplet_handles(&mut cluster, &1u32.to_be_bytes()).await;

            // Kill 2/3 replicas containing the entry
            relevant_droplets.remove(0).shutdown().await;
            relevant_droplets.remove(0).shutdown().await;

            // Try to read the entry while 2/3 nodes are dead, the quorum should fail
            let Err(err) = cluster.get(&1u32.to_be_bytes()).await else {
                panic!("expected error!");
            };

            assert!(matches!(
                err,
                ClusterError::DropletError(DropletError::PeerError(_))
            ));
            assert_error_must_contain(err, &["quorum error"]);
        }

        #[tokio::test]
        async fn put_when_node_missing() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            // n replicas should now contain the entry
            assert!(
                cluster
                    .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                    .await
                    .is_ok()
            );

            // Find and detach replica handles/clients for this key
            let mut relevant_droplets =
                detach_replica_droplet_handles(&mut cluster, &1u32.to_be_bytes()).await;

            // Kill first replica containing the entry
            relevant_droplets.remove(0).shutdown().await;

            // Perform another write of the same key. The node we have just killed should not
            // respond, but the write should still go through
            assert!(
                cluster
                    .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                    .await
                    .is_ok()
            );

            // Kill second replica containing the entry (Break Quorum)
            relevant_droplets.remove(0).shutdown().await;

            // We expect a quorum failure
            let Err(err) = cluster.put(&1u32.to_be_bytes(), &1u32.to_be_bytes()).await else {
                panic!("expected error");
            };

            assert!(matches!(
                err,
                ClusterError::DropletError(DropletError::PeerError(_))
            ));
            assert_error_must_contain(err, &["quorum error", "ConnectError"]);
        }

        #[tokio::test]
        async fn keys_and_length() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            let clients = build_internal_clients_for_droplets(&cluster).await;

            // Fill the cluster
            put_assert_ok(&cluster, 0, 100).await;
            assert_eq!(cluster.length().await.unwrap(), 100);

            // All of the keys should be present
            let keys = cluster.keys().await.unwrap();
            for i in 0..100u32 {
                assert!(keys.contains(&Box::from(i.to_be_bytes())));
            }

            // Remove first 50 keys
            for i in 0..50u32 {
                assert!(cluster.remove(&i.to_be_bytes()).await.is_ok());
            }
            assert_eq!(cluster.length().await.unwrap(), 50);

            //  the keys() call shouldn't include the removed keys
            let keys = cluster.keys().await.unwrap();
            for i in 0..50u32 {
                assert!(!keys.contains(&Box::from(i.to_be_bytes())));
            }

            // Replace remainig 50 values to a tombstone for a single responsible replica
            for i in 50..100u32 {
                for client in clients.values() {
                    if let Some(v) = client.get(&i.to_be_bytes()).await.unwrap()
                        && !ClusterDataEnvelopeHeader::decode(&v)
                            .unwrap()
                            .is_tombstone()
                    {
                        assert!(
                            client
                                .put(&i.to_be_bytes(), &ClusterDataEnvelope::tombstone().encode())
                                .await
                                .is_ok()
                        );
                        break;
                    }
                }
            }

            // The tombstones are the freshest entries across the cluster, so the keys() should be empty
            assert!(cluster.keys().await.unwrap().is_empty());
            assert_eq!(cluster.length().await.unwrap(), 0);
        }

        #[tokio::test]
        async fn failfast_heartbeat_kills_cluster() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default().heartbeat(
                ClusterHeartbeat::default()
                    .frequency(Frequency::EveryDuration(Duration::from_millis(250)))
                    .fail_action(HeartbeatFailAction::Failfast),
            );
            let mut cluster = LocalCluster::start(dir.path(), options).unwrap();

            let clients = build_internal_clients_for_droplets(&cluster).await;

            // Cluster is healthy on startup
            assert!(cluster.ping_all().await.is_ok());

            // After we kill a node, we expect it to not respond to pings
            let first = *cluster.handles.keys().next().unwrap();
            let handle = cluster.handles.remove(&first).unwrap();
            handle.shutdown().await;
            assert!(cluster.clients.get(&first).unwrap().ping().await.is_err());

            // Ensure we wait out the ping time
            let _ = tokio::time::sleep(Duration::from_millis(250 * 2)).await;

            // Verify every node is not responding to the ping
            for client in clients.values() {
                assert!(client.ping().await.is_err());
            }
        }

        #[tokio::test]
        async fn ignore_heartbeat_does_nothing() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default().heartbeat(
                ClusterHeartbeat::default()
                    .frequency(Frequency::EveryDuration(Duration::from_millis(250)))
                    .fail_action(HeartbeatFailAction::Ignore),
            );
            let mut cluster = LocalCluster::start(dir.path(), options).unwrap();

            // Cluster is healthy on startup
            assert!(cluster.ping_all().await.is_ok());

            // After we kill a node, we expect it to not respond to pings
            let first = *cluster.handles.keys().next().unwrap();
            let handle = cluster.handles.remove(&first).unwrap();
            handle.shutdown().await;
            assert!(
                cluster
                    .clients
                    .remove(&first)
                    .unwrap()
                    .ping()
                    .await
                    .is_err()
            );

            // Ensure we wait out the ping time
            let _ = tokio::time::sleep(Duration::from_millis(250 * 2)).await;

            // Verify every live node is responding to the ping
            assert!(cluster.ping_all().await.is_ok());
        }

        #[tokio::test]
        async fn suspect_dead_droplet_removed_from_nodes() {
            const HB_FREQUENCY_MILLIS: u64 = 250;
            const HB_SLEEP_MILLIS: u64 = HB_FREQUENCY_MILLIS * 2;

            let dir = tempfile::tempdir().unwrap();
            // Enforce a strict quorum so all n replicas should respond
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default()
                .sharding_factor(4)
                .quorum(
                    ClusterQuorum::default()
                        .n_replicas(3)
                        .r_quorum(3)
                        .w_quorum(3),
                )
                .heartbeat(
                    ClusterHeartbeat::default()
                        .frequency(Frequency::EveryDuration(Duration::from_millis(
                            HB_FREQUENCY_MILLIS,
                        )))
                        .fail_action(HeartbeatFailAction::Suspect)
                        .startup_grace_pings(2)
                        .max_pings_before_evict(1),
                );

            let mut cluster = LocalCluster::start(dir.path(), options).unwrap();

            // Fill 3 replicas with an entry
            assert!(
                cluster
                    .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                    .await
                    .is_ok()
            );

            // Kill one of the replicas
            let mut replicas =
                detach_replica_droplet_handles(&mut cluster, &1u32.to_be_bytes()).await;
            replicas.remove(0).shutdown().await;

            // Wait for the Droplet to get evicted by peers:
            // 2 Grace Pings * 250*2 + 1 Missed Ping * 250*2 + 1 Dead Ping * 250*2
            let _ = tokio::time::sleep(Duration::from_millis(
                2 * HB_SLEEP_MILLIS + 2 * HB_SLEEP_MILLIS,
            ))
            .await;

            // At this point the peers have kicked the dead node from their topologies, so when they
            // try to write, they will be directed to the next replica

            // Verify the write passess
            assert!(
                cluster
                    .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                    .await
                    .is_ok()
            );

            // Verify the remaining replica contains the entry
            let ic = DropletInternalServiceClientWrapper::connect_lazy(
                cluster.clients.keys().next().unwrap(),
            )
            .unwrap();

            assert!(ic.contains(&1u32.to_be_bytes()).await.unwrap());

            assert_eq!(cluster.topology().await.unwrap().len(), 3);
        }

        #[tokio::test]
        async fn options() {
            let dir = tempfile::tempdir().unwrap();
            let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
            let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

            let ret_options: ClusterOptions<BitcaskInstance> = cluster.options().await.unwrap();
            assert_eq!(options.sharding_factor, ret_options.sharding_factor);
            assert_eq!(options.vnodes_per_shard, ret_options.vnodes_per_shard);
            assert_eq!(options.quorum, ret_options.quorum);
            assert_eq!(options.heartbeat, ret_options.heartbeat);

            // TODO: Actually serialize/deserialize node options (somehow)
            // assert_eq!(BitcaskOptions::default(), ret_options.node_options);
        }

        mod anti_entropy {
            use std::collections::HashMap;

            use crate::options::{AntiEntropyFailAction, ClusterAntiEntropy};

            use super::*;

            #[tokio::test]
            async fn corrects_inconsistencies_fresher_data() {
                let dir = tempfile::tempdir().unwrap();
                let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default()
                    .sharding_factor(3)
                    .quorum(
                        ClusterQuorum::default()
                            .n_replicas(3)
                            .r_quorum(3)
                            .w_quorum(3),
                    )
                    .anti_entropy(
                        ClusterAntiEntropy::default()
                            .frequency(Frequency::EveryDuration(Duration::from_millis(250)))
                            .fail_action(AntiEntropyFailAction::Ignore),
                    );
                let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

                let mut clients: Vec<DropletInternalServiceClientWrapper> =
                    build_internal_clients_for_droplets(&cluster)
                        .await
                        .into_values()
                        .collect();

                assert!(
                    cluster
                        .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                        .await
                        .is_ok()
                );

                // Ensure the cluster is consistent
                for client in clients.iter() {
                    assert_eq!(
                        &*ClusterDataEnvelope::decode(
                            &client.get(&1u32.to_be_bytes()).await.unwrap().unwrap()
                        )
                        .unwrap()
                        .data,
                        &1u32.to_be_bytes()
                    );
                }

                // Add a fresher entry to one of the Droplets
                let first = clients.remove(0);
                assert!(
                    first
                        .put(
                            &1u32.to_be_bytes(),
                            &ClusterDataEnvelope::new(&2u32.to_be_bytes()).encode()
                        )
                        .await
                        .is_ok()
                );

                // Anti-Entropy process within every Droplet should challenge every other node and
                // pull the latest entries.

                // Ensure we wait out the anti-entropy time (allow 2 cycles and 2x that to ensure
                // it's done)
                let _ = tokio::time::sleep(Duration::from_millis(250 * 2 * 2)).await;

                // By now the cluster should be consistent, so we check that every node has the
                // latest entry
                for client in clients.iter() {
                    assert_eq!(
                        &*ClusterDataEnvelope::decode(
                            &client.get(&1u32.to_be_bytes()).await.unwrap().unwrap()
                        )
                        .unwrap()
                        .data,
                        &2u32.to_be_bytes()
                    );
                }
            }

            #[tokio::test]
            async fn corrects_inconsistencies_missing_data() {
                let dir = tempfile::tempdir().unwrap();
                let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default()
                    .sharding_factor(3)
                    .quorum(
                        ClusterQuorum::default()
                            .n_replicas(3)
                            .r_quorum(3)
                            .w_quorum(3),
                    )
                    .anti_entropy(
                        ClusterAntiEntropy::default()
                            .frequency(Frequency::EveryDuration(Duration::from_millis(250)))
                            .fail_action(AntiEntropyFailAction::Ignore),
                    );
                let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

                let mut clients: Vec<DropletInternalServiceClientWrapper> =
                    build_internal_clients_for_droplets(&cluster)
                        .await
                        .into_values()
                        .collect();

                // Add an entry to one of the Droplets
                let first = clients.remove(0);
                assert!(
                    first
                        .put(
                            &1u32.to_be_bytes(),
                            &ClusterDataEnvelope::new(&2u32.to_be_bytes()).encode()
                        )
                        .await
                        .is_ok()
                );

                // The Anti-Entropy task of every Droplet will eventually challenge the one that has
                // the entry.

                // Ensure we wait out the anti-entropy time (allow 2 cycles and 2x that to ensure
                // it's done)
                let _ = tokio::time::sleep(Duration::from_millis(250 * 2 * 2)).await;

                // By now the Anti-Entropy should have corrected the inconsistencies
                for client in clients {
                    assert_eq!(
                        &*ClusterDataEnvelope::decode(
                            &client.get(&1u32.to_be_bytes()).await.unwrap().unwrap()
                        )
                        .unwrap()
                        .data,
                        &2u32.to_be_bytes()
                    );
                }
            }

            #[tokio::test]
            async fn targets_only_relevant_droplets() {
                let dir = tempfile::tempdir().unwrap();
                let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default()
                    .quorum(
                        ClusterQuorum::default()
                            .n_replicas(3)
                            .r_quorum(3)
                            .w_quorum(3),
                    )
                    .anti_entropy(
                        ClusterAntiEntropy::default()
                            .frequency(Frequency::EveryDuration(Duration::from_millis(250)))
                            .fail_action(AntiEntropyFailAction::Ignore),
                    );

                let mut cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

                // Write an entry to the cluster
                assert!(
                    cluster
                        .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                        .await
                        .is_ok()
                );

                // Find the droplets that contain the value
                let (mut relevant_droplets, irrelevant_droplets) =
                    get_droplets_for_key(&mut cluster, &1u32.to_be_bytes()).await;

                // Add a fresher entry to the first droplet
                let first = relevant_droplets.remove(0);
                assert!(
                    first
                        .put(
                            &1u32.to_be_bytes(),
                            &ClusterDataEnvelope::new(&2u32.to_be_bytes()).encode()
                        )
                        .await
                        .is_ok()
                );

                // Ensure we wait out the anti-entropy cycle time (allow 2 cycles and 2x that to ensure
                // it's done)
                let _ = tokio::time::sleep(Duration::from_millis(250 * 2 * 2)).await;

                // By now the Anti-Entropy should have corrected the inconsistencies
                for client in relevant_droplets {
                    assert_eq!(
                        &*ClusterDataEnvelope::decode(
                            &client.get(&1u32.to_be_bytes()).await.unwrap().unwrap()
                        )
                        .unwrap()
                        .data,
                        &2u32.to_be_bytes()
                    );
                }

                // Irrelevant Droplets shouldn't have pulled the value that didn't belong to them
                // before anti-entropy ran.
                for client in irrelevant_droplets {
                    assert!(&client.get(&1u32.to_be_bytes()).await.unwrap().is_none());
                }
            }

            #[tokio::test]
            async fn does_not_modify_cluster_state() {
                let dir = tempfile::tempdir().unwrap();
                let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default()
                    .quorum(
                        ClusterQuorum::default()
                            .n_replicas(3)
                            .r_quorum(3)
                            .w_quorum(3),
                    )
                    .anti_entropy(
                        ClusterAntiEntropy::default()
                            .frequency(Frequency::EveryDuration(Duration::from_millis(250)))
                            .fail_action(AntiEntropyFailAction::Ignore),
                    );

                let cluster = LocalCluster::start(dir.path(), options.clone()).unwrap();

                // Write 100 entries to the cluster
                put_assert_ok(&cluster, 0, 100).await;

                // Produce a snapshot of every Droplet in a cluster
                let snapshot = produce_range_snapshot_for_cluster(&cluster, 0, 100).await;

                // Ensure we wait out the anti-entropy cycle time (allow 2 cycles and 4x that to ensure it's done)
                let _ = tokio::time::sleep(Duration::from_millis(250 * 2 * 4)).await;

                assert_eq!(
                    snapshot,
                    produce_range_snapshot_for_cluster(&cluster, 0, 100).await
                );
            }
        }
    }
}
