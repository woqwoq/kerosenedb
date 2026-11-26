use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bitcask::KeyValueDatabase;
use tokio::sync::watch::{Receiver, Sender};
use tonic::{
    Status,
    transport::{Channel, Server},
};

use crate::{
    cluster::{DropletHandle, SHARD_SUBDIR_FORMAT},
    droplet::{
        client::DropletInternalServiceClientWrapper,
        transport_types::{
            droplet_internal_service_server::DropletInternalServiceServer,
            droplet_service_server::DropletServiceServer,
            keys_internal_response::{KeyEntry, key_entry::RpcClusterDataEnvelopeHeader},
        },
    },
    envelope::{ClusterDataEnvelope, ClusterDataEnvelopeHeader},
    error::{DropletError, QuorumError},
    options::{ClusterOptions, HeartbeatFailAction},
    ring::HashRing,
};

pub struct Droplet<DB: KeyValueDatabase, C = Channel> {
    id: usize,
    dir: PathBuf,
    options: ClusterOptions<DB>,

    pub(super) db: Arc<DB>,
    ring: HashRing<SocketAddr>,
    pub(super) peers: Arc<RwLock<HashMap<SocketAddr, DropletPeer<C>>>>,
    pub running_address: SocketAddr,
}

impl<DB: KeyValueDatabase> Clone for Droplet<DB> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            dir: self.dir.clone(),
            options: self.options.clone(),
            db: self.db.clone(),
            ring: self.ring.clone(),
            peers: self.peers.clone(),
            running_address: self.running_address,
        }
    }
}

// TODO: Add healthcheck background job
impl<DB: KeyValueDatabase> Droplet<DB> {
    pub fn new(
        id: usize,
        dir: &Path,
        options: ClusterOptions<DB>,
        running_address: &SocketAddr,
        startup_peers: &[SocketAddr],
    ) -> Result<Self, DropletError> {
        options.validate()?;
        let mut dir = dir.to_path_buf();
        dir.push(format!("{SHARD_SUBDIR_FORMAT}{id}"));
        let db =
            Arc::new(DB::open(&dir, options.node_options.clone()).map_err(|e| {
                DropletError::EngineStartupFailure(Status::internal(e.to_string()))
            })?);

        let mut ring = HashRing::default();
        let mut peers = HashMap::new();

        for peer_addr in startup_peers {
            ring.add_node(*peer_addr);
            peers.insert(*peer_addr, DropletPeer::new(peer_addr));
        }

        // Wrap a shared resource
        let peers = Arc::new(RwLock::new(peers));

        Ok(Self {
            id,
            dir,
            options,
            db,
            ring,
            peers,
            running_address: *running_address,
        })
    }

    async fn server_loop_task(droplet: Droplet<DB>, addr: &SocketAddr, mut rx: Receiver<()>)
    where
        DB: KeyValueDatabase + Send + Sync + 'static,
        DB::Options: Send + Sync + 'static,
    {
        Server::builder()
            .add_service(DropletServiceServer::new(droplet.clone()))
            .add_service(DropletInternalServiceServer::new(droplet.clone()))
            .serve_with_shutdown(*addr, async { drop(rx.changed().await) })
            .await
            .unwrap();
    }

    async fn heartbeat_task(&self, mut rx: Receiver<()>, tx: Sender<()>) {
        'heartbeat: loop {
            if tokio::time::timeout(
                Duration::from(self.options.heartbeat.frequency.clone()),
                rx.changed(),
            )
            .await
            .is_ok()
            {
                break;
            }

            for addr in self.get_all_peer_addresses() {
                if addr != self.running_address {
                    let client = self.get_peer_client(&addr).unwrap();

                    let ping_ok = client.ping().await.is_ok();
                    println!(
                        "[PING]{}|{} -> {addr}:{}",
                        SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .expect("Clock may have gone backwards")
                            .as_millis(),
                        self.running_address,
                        if ping_ok { "OK" } else { "ERR" }
                    );

                    match self.options.heartbeat.fail_action {
                        HeartbeatFailAction::Suspect => {
                            self.update_peer_state(&addr, ping_ok);
                        }
                        HeartbeatFailAction::Failfast => {
                            if !ping_ok {
                                tx.send(()).unwrap();
                                break 'heartbeat;
                            }
                        }
                        HeartbeatFailAction::Ignore => {}
                    }
                }
            }
        }
    }

    pub fn run(self) -> DropletHandle
    where
        DB: KeyValueDatabase + Send + Sync + 'static,
        DB::Options: Send + Sync + 'static,
    {
        let addr = self.running_address;

        let (shutdown_tx1, shutdown_rx1) = tokio::sync::watch::channel::<()>(());
        let shutdown_tx2 = shutdown_tx1.clone();
        let shutdown_rx2 = shutdown_rx1.clone();

        let task = tokio::spawn(async move {
            let droplet_server = Self::server_loop_task(self.clone(), &addr, shutdown_rx1);
            let heartbeat = self.heartbeat_task(shutdown_rx2, shutdown_tx2);
            let _ = tokio::join!(droplet_server, heartbeat);
        });

        DropletHandle::new(task, shutdown_tx1)
    }

    fn update_peer_state(&self, addr: &SocketAddr, ping_ok: bool) {
        self.peers
            .write()
            .unwrap()
            .get_mut(addr)
            .unwrap()
            .update_state(ping_ok);
    }

    fn get_all_peer_addresses(&self) -> Vec<SocketAddr> {
        self.peers.read().unwrap().keys().cloned().collect()
    }

    fn get_all_peer_clients(&self) -> Vec<DropletInternalServiceClientWrapper> {
        self.peers
            .read()
            .unwrap()
            .values()
            .map(|peer| peer.client.clone())
            .collect()
    }

    fn get_peer_client(&self, addr: &SocketAddr) -> Option<DropletInternalServiceClientWrapper> {
        self.peers
            .read()
            .unwrap()
            .get(addr)
            .map(|peer| peer.client.clone())
    }

    fn get_shards_for_key(&self, k: &[u8]) -> Result<Vec<SocketAddr>, DropletError> {
        self.ring
            .get_node_replicated(&k, self.options.quorum.n_replicas)
            .ok_or(DropletError::EmptyCluster)
    }

    pub async fn put_coordinated(
        &self,
        k: &[u8],
        v: ClusterDataEnvelope,
    ) -> Result<(), DropletError> {
        if self.ring.is_empty() {
            return Err(DropletError::EmptyCluster);
        }

        // Ask HashRing what nodes will house the new KV pair: First node as per the hashed key and
        // n clockwise-next replicas according to quorum
        let db_ids = self.get_shards_for_key(k)?;

        // Perform the operation for every node and count acks
        // TODO: add proper handling for a node that failed
        let mut failures: Vec<Status> = Vec::new();
        let mut acks = 0usize;

        for db_addr in db_ids {
            // When the current node (coordinator) is one of the replicas we do a local write
            if db_addr == self.running_address {
                match self.db.put(k, &v.encode()) {
                    Ok(()) => acks += 1,
                    Err(e) => failures.push(Status::internal(format!("{e}"))),
                }
                continue;
            }

            // Otherwise we do a network call through an internal service
            let db = self
                .get_peer_client(&db_addr)
                .ok_or(DropletError::RingNotSynchronized)?;

            match db.put(k, &v.encode()).await {
                Ok(_) => acks += 1,
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if acks < self.options.quorum.w_quorum {
            return Err(DropletError::QuorumError(
                QuorumError::WriteQuorumUnsatisfied(failures),
            ));
        }

        Ok(())
    }

    pub async fn get_coordinated(&self, k: &[u8]) -> Result<Option<Box<[u8]>>, DropletError> {
        // TODO: Return None instead of Error?
        if self.ring.is_empty() {
            return Err(DropletError::EmptyCluster);
        }

        // Ask HashRing what nodes house the given key: First node as per the hashed key and
        // n clockwise-next replicas according to quorum
        let db_addrs = self.get_shards_for_key(k)?;

        // TODO: add proper handling for a node that failed
        let mut failures: Vec<Status> = Vec::new();

        type ShardRetrievedData = (SocketAddr, Option<Box<[u8]>>);
        let mut retrieved: Vec<ShardRetrievedData> = Vec::new();

        // Perform the operation for every node and count acks
        for db_addr in db_addrs {
            // When the current node (coordinator) is one of the replicas we do a local write
            if db_addr == self.running_address {
                match self.db.get(k) {
                    Ok(value) => retrieved.push((db_addr, value)),
                    Err(e) => failures.push(Status::internal(format!("{e}"))),
                }
                continue;
            }

            // Otherwise we do a network call through an internal service
            let db = self
                .get_peer_client(&db_addr)
                .ok_or(DropletError::RingNotSynchronized)?;

            match db.get(k).await {
                Ok(v) => retrieved.push((db_addr, v)),
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if retrieved.len() < self.options.quorum.r_quorum {
            return Err(DropletError::QuorumError(
                QuorumError::ReadQuorumUnsatisfied(failures),
            ));
        }

        // We need to make sure the data from every node is consistent with each other, otherwise
        // we look at the timestamp from the envelope
        type ShardRetrievedEnvelope = (SocketAddr, ClusterDataEnvelope);
        let mut dbs_to_patch: Vec<SocketAddr> = Vec::new();
        let mut somes: Vec<ShardRetrievedEnvelope> = Vec::new();
        for (db_id, bytes) in retrieved.into_iter() {
            match bytes {
                Some(bytes) => match ClusterDataEnvelope::decode(&bytes) {
                    Ok(envelope) => somes.push((db_id, envelope)),
                    Err(e) => return Err(DropletError::ClusterDataEnvelopeError(e)), // TODO:
                                                                                     // This failure shouldn't be fatal as long as the quorum is satisfied
                },
                None => dbs_to_patch.push(db_id), // When entry is not found, we assume the shard is inconsistent. When at least one Some is found, we verify and perform read-repair
            }
        }

        // Get the entry with the freshest timestamp
        // Somes will contain either a real value or the fact the the entry has been deleted (tombstone), so
        // looking at the timestamp alone is sufficient to find the freshest entry
        if let Some((_, newest)) = somes.iter().max_by_key(|(_, data)| data.header.timestamp) {
            let outdated: Vec<SocketAddr> = somes
                .iter()
                .filter(|(_, envelope)| newest.header.timestamp > envelope.header.timestamp)
                .map(|(db_addr, _)| *db_addr)
                .collect();
            dbs_to_patch.extend_from_slice(&outdated); // Shards that returned None and shards that
            // have outdated data

            // Best effort read-repair
            let _ = self
                .patch_inconsistent_shards(&dbs_to_patch, k, newest)
                .await;

            // If we see a concrete tombstone, we know for a fact the entry is gone
            if newest.is_tombstone() {
                return Ok(None);
            }

            return Ok(Some(newest.data.to_owned()));
        }

        // At this point we know for a fact that there has been no write of this entry, so we return none
        Ok(None)
    }

    pub async fn contains_coordinated(&self, k: &[u8]) -> Result<bool, DropletError> {
        Ok(self.get_coordinated(k).await?.is_some())
    }

    pub async fn keys_coordinated(&self) -> Result<Vec<Box<[u8]>>, DropletError> {
        if self.ring.is_empty() {
            return Err(DropletError::EmptyCluster);
        }

        let mut keys: HashMap<Vec<u8>, RpcClusterDataEnvelopeHeader> = HashMap::new();
        // TODO: Have a separate branch for a local read using self.db.get() + manual translate into
        // ClusterDataEnvelopeHeader
        let clients = self.get_all_peer_clients();

        for client in clients {
            match client.keys().await {
                Ok(key_entries) => {
                    for key in key_entries {
                        match keys.get(&key.key) {
                            Some(existing) => {
                                let other_header = key.header()?;
                                if existing.timestamp < other_header.timestamp {
                                    keys.insert(key.key.clone(), other_header);
                                }
                            }
                            None => {
                                keys.insert(key.key.clone(), key.header()?);
                            }
                        };
                    }
                }
                Err(s) => return Err(DropletError::PeerError(s)), // We can't return an inconsistent data here or
                                                                  // recover from this failure, so we treat it fatal
            }
        }

        Ok(keys
            .into_iter()
            .filter(|(_, header)| !header.is_tombstone)
            .map(|(k, _)| k.into_boxed_slice())
            .collect())
    }

    async fn patch_inconsistent_shards(
        &self,
        dbs_to_patch: &[SocketAddr],
        k: &[u8],
        newest: &ClusterDataEnvelope,
    ) -> Result<(), DropletError> {
        for db_to_patch in dbs_to_patch {
            let Some(peer) = self.get_peer_client(db_to_patch) else {
                continue;
            };

            let _ = peer
                .put(k, &newest.encode())
                .await
                .map_err(DropletError::ReadPatchError);
        }
        Ok(())
    }

    pub fn keys_internal(&self) -> Result<Vec<KeyEntry>, DropletError> {
        let mut keys = Vec::new();
        for key in self.db.keys() {
            let Some(bytes) = self
                .db
                .get(&key)
                .map_err(|e| DropletError::EngineFailure(Status::internal(format!("{e}"))))?
            else {
                continue;
            };

            match ClusterDataEnvelopeHeader::decode(&bytes) {
                Ok(envelope) => keys.push(KeyEntry::new(key, envelope)),
                Err(e) => return Err(DropletError::ClusterDataEnvelopeError(e)), // Corrupted data, so we skip for now
            }
        }

        Ok(keys)
    }
}

const DEFAULT_GRACE_PINGS: usize = 1;
const DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION: usize = 3;

#[derive(Clone)]
pub struct DropletPeer<C = Channel> {
    pub(super) client: DropletInternalServiceClientWrapper<C>,
    pub(super) state: PeerState,
}

impl DropletPeer {
    pub fn new(addr: &SocketAddr) -> Self {
        Self {
            client: DropletInternalServiceClientWrapper::connect_lazy(addr).unwrap(),
            state: PeerState::StartupGrace(DEFAULT_GRACE_PINGS),
        }
    }

    pub fn update_state(&mut self, ping_ok: bool) {
        self.state = match (ping_ok, self.state.clone()) {
            (true, PeerState::Dead) => PeerState::Dead, // TODO: Re-add the node
            // into the cluster
            (true, _) => PeerState::Ok,
            (false, PeerState::StartupGrace(n)) => {
                if n > 0 {
                    PeerState::StartupGrace(n - 1)
                } else {
                    PeerState::MissedPing(1)
                }
            }
            (false, PeerState::Ok) => PeerState::MissedPing(1),
            (false, PeerState::MissedPing(n)) => {
                if n < DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION {
                    PeerState::MissedPing(n + 1)
                } else {
                    PeerState::Dead
                }
            }
            (false, PeerState::Dead) => PeerState::Dead,
        };
    }
}

#[derive(Debug, Clone)]
pub enum PeerState {
    StartupGrace(usize),
    Ok,
    MissedPing(usize),
    Dead,
}
