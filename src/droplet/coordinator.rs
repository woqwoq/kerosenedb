use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use bitcask::KeyValueDatabase;
use merkle_search_tree::MerkleSearchTree;
use tokio::sync::watch::{Receiver, Sender};
use tonic::{
    Status,
    transport::{Channel, Server},
};

use crate::{
    cluster::{DropletHandle, SHARD_SUBDIR_FORMAT},
    droplet::{
        rpc_utils::AntiEntropyDigest,
        topology::{DropletTopology, PeerState},
        transport_types::{
            anti_entropy_range_scan_internal_request::RpcScanRange,
            anti_entropy_range_scan_internal_response::KeyValueEntry,
            droplet_internal_service_server::DropletInternalServiceServer,
            droplet_service_server::DropletServiceServer,
            keys_internal_response::{KeyEntry, key_entry::RpcClusterDataEnvelopeHeader},
            topology_response::TopologyView,
        },
    },
    envelope::{ClusterDataEnvelope, ClusterDataEnvelopeHeader},
    error::{DropletError, QuorumError, RpcDecodeError},
    log::{emit_droplet_start_log, emit_heartbeat_log},
    options::{ClusterOptions, HeartbeatFailAction},
};

pub struct Droplet<DB: KeyValueDatabase, C = Channel> {
    id: usize,
    dir: PathBuf,
    pub options: ClusterOptions<DB>,

    pub db: Arc<DB>,
    pub topology: Arc<DropletTopology<C>>,
}

impl<DB: KeyValueDatabase> Clone for Droplet<DB> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            dir: self.dir.clone(),
            options: self.options.clone(),
            db: self.db.clone(),
            topology: self.topology.clone(),
        }
    }
}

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

        let topology = Arc::new(DropletTopology::with_options(&options, running_address));

        for peer_addr in startup_peers {
            if peer_addr != running_address {
                topology.add_peer(peer_addr);
            }
        }

        Ok(Self {
            id,
            dir,
            options,
            db,
            topology,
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
                self.options.heartbeat.frequency.clone().into(),
                rx.changed(),
            )
            .await
            .is_ok()
            {
                break;
            }

            for addr in self.topology.peer_addresses() {
                // TODO: Think through what happens here
                let Some(client) = self.topology.get_peer(&addr).map(|p| p.client) else {
                    continue;
                };

                let ping_ok = client.ping().await.is_ok();
                emit_heartbeat_log(&self.topology.own_address, &addr, ping_ok);

                match self.options.heartbeat.fail_action {
                    HeartbeatFailAction::Suspect => {
                        // TODO: Make this operation atomic (move the internal locks to be
                        // managed by the Droplet)
                        if let Some(state) = self.topology.update_peer_state(&addr, ping_ok)
                            && matches!(state, PeerState::Dead)
                        {
                            self.topology.evict_peer(&addr);
                        }
                    }
                    HeartbeatFailAction::Failfast => {
                        if !ping_ok {
                            let _ = tx.send(());
                            break 'heartbeat;
                        }
                    }
                    HeartbeatFailAction::Ignore => {}
                }
            }
        }
    }

    async fn anti_entropy_task(&self, mut rx: Receiver<()>, tx: Sender<()>) {
        'anti_entropy: loop {
            if tokio::time::timeout(
                self.options.anti_entropy.clone().frequency.into(),
                rx.changed(),
            )
            .await
            .is_ok()
            {
                break;
            }

            // Gather all of the keys this Droplet owns
            let mut my_keys: HashMap<Box<[u8]>, ClusterDataEnvelopeHeader> = HashMap::default();
            for key in self.db.keys() {
                if let Ok(Some(bytes)) = self.db.get(&key)
                    && let Ok(envelope_header) = ClusterDataEnvelopeHeader::decode(&bytes)
                {
                    my_keys.insert(key, envelope_header);
                }
            }

            // Build a Merkle Tree per relevant Droplet
            // TODO: Move this loop to the key gather above
            let mut trees: HashMap<
                SocketAddr,
                MerkleSearchTree<Box<[u8]>, ClusterDataEnvelopeHeader>,
            > = HashMap::new();

            for (key, header) in my_keys.iter() {
                for droplet_addr in self.topology.get_shards_for_key(key).unwrap() {
                    if self.topology.own_address == droplet_addr {
                        continue;
                    }

                    trees
                        .entry(droplet_addr)
                        .and_modify(|tree| tree.upsert(key.clone(), header))
                        .or_default()
                        .upsert(key.clone(), header);
                }
            }

            // Challenge Droplets with their relevant items that we contain
            for droplet_addr in self.topology.peer_addresses() {
                // This node acts as a coordinator in this case and is reponsible for solving the
                // conflict if present.
                if let Some(peer) = self.topology.get_peer(&droplet_addr) {
                    // TODO: Optionally propagate the failure. I would think anti-entropy failure
                    // shouldn't be critical but for high consisntency might as well be.
                    if let Ok(other_digest) = peer
                        .client
                        .anti_entropy_digest(&self.topology.own_address)
                        .await
                    {
                        let mut own_tree = trees.remove(&droplet_addr).unwrap_or_default();
                        // TODO: Remove unwrap
                        let own_digest = AntiEntropyDigest::new(
                            own_tree.root_hash().as_bytes().to_vec(),
                            own_tree.serialise_page_ranges().unwrap(),
                        );

                        if let Some(diff) = own_digest.diff(&other_digest) {
                            // TODO: Request the keys that are in the diff ranges from the peer
                            let range: Vec<RpcScanRange> =
                                diff.into_iter().map(RpcScanRange::from).collect();

                            if let Ok(scan) = peer
                                .client
                                .anti_entropy_range_scan(&self.topology.own_address, &range)
                                .await
                            {
                                for kv_pair in scan {
                                    let Ok(other_envelope) =
                                        ClusterDataEnvelope::decode(&kv_pair.value)
                                    else {
                                        break 'anti_entropy; // TODO: For now
                                    };

                                    if let Some(my_header) =
                                        my_keys.get(&kv_pair.key.clone().into_boxed_slice())
                                    {
                                        if my_header.timestamp < other_envelope.header.timestamp {
                                            // Best effort for now
                                            let _ =
                                                self.db.put(&kv_pair.key, &other_envelope.encode());
                                        }
                                    } else {
                                        // Best effort for now
                                        let _ = self.db.put(&kv_pair.key, &other_envelope.encode());
                                    }
                                }
                            }
                        }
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
        let addr = self.topology.own_address;

        let (server_loop_tx, server_loop_rx) = tokio::sync::watch::channel::<()>(());
        let (heartbeat_tx, heartbeat_rx) = (server_loop_tx.clone(), server_loop_rx.clone());
        let (anti_entropy_tx, anti_entropy_rx) = (server_loop_tx.clone(), server_loop_rx.clone());

        let task = tokio::spawn(async move {
            let droplet_server = Self::server_loop_task(self.clone(), &addr, server_loop_rx);
            let heartbeat = self.heartbeat_task(heartbeat_rx, heartbeat_tx);
            let anti_entropy = self.anti_entropy_task(anti_entropy_rx, anti_entropy_tx);

            let _ = tokio::join!(droplet_server, heartbeat, anti_entropy);
        });

        emit_droplet_start_log(&addr);
        DropletHandle::new(task, server_loop_tx)
    }

    pub async fn put_coordinated(
        &self,
        k: &[u8],
        v: ClusterDataEnvelope,
    ) -> Result<(), DropletError> {
        // Ask HashRing what nodes will house the new KV pair: First node as per the hashed key and
        // n clockwise-next replicas according to quorum
        let db_ids = self.topology.get_shards_for_key(k)?;

        // Perform the operation for every node and count acks
        // TODO: add proper handling for a node that failed
        let mut failures: Vec<Status> = Vec::new();
        let mut acks = 0usize;

        for db_addr in db_ids {
            // When the current node (coordinator) is one of the replicas we do a local write
            if db_addr == self.topology.own_address {
                match self.db.put(k, &v.encode()) {
                    Ok(()) => acks += 1,
                    Err(e) => failures.push(Status::internal(format!("{e}"))),
                }
                continue;
            }

            // Otherwise we do a network call through an internal service
            let db = self
                .topology
                .get_peer(&db_addr)
                .map(|p| p.client)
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
        // Ask HashRing what nodes house the given key: First node as per the hashed key and
        // n clockwise-next replicas according to quorum
        let db_addrs = self.topology.get_shards_for_key(k)?;

        let mut failures: Vec<Status> = Vec::new();

        type ShardRetrievedData = (SocketAddr, Option<Box<[u8]>>);
        let mut retrieved: Vec<ShardRetrievedData> = Vec::new();

        // Perform the operation for every node and count acks
        for db_addr in db_addrs {
            // When the current node (coordinator) is one of the replicas we do a local write
            if db_addr == self.topology.own_address {
                match self.db.get(k) {
                    Ok(value) => retrieved.push((db_addr, value)),
                    Err(e) => failures.push(Status::internal(format!("{e}"))),
                }
                continue;
            }

            // Otherwise we do a network call through an internal service
            let db = self
                .topology
                .get_peer(&db_addr)
                .map(|p| p.client)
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

    pub fn get_latest_keys(
        latest_keys: &mut HashMap<Vec<u8>, RpcClusterDataEnvelopeHeader>,
        key_entries: Vec<KeyEntry>,
    ) -> Result<(), DropletError> {
        for key in key_entries {
            match latest_keys.get(&key.key) {
                Some(existing) => {
                    let other_header = key.header()?;
                    if existing.timestamp < other_header.timestamp {
                        latest_keys.insert(key.key.clone(), other_header);
                    }
                }
                None => {
                    latest_keys.insert(key.key.clone(), key.header()?);
                }
            };
        }
        Ok(())
    }

    pub async fn keys_coordinated(&self) -> Result<Vec<Box<[u8]>>, DropletError> {
        let mut latest_keys: HashMap<Vec<u8>, RpcClusterDataEnvelopeHeader> = HashMap::new();

        // Handle Droplet's own local keys
        match self.keys_internal() {
            Ok(key_entries) => Self::get_latest_keys(&mut latest_keys, key_entries)?,
            Err(e) => return Err(e), // We can't return an inconsistent data here or
                                     // recover from this failure, so we treat it fatal
        };

        // Handle Peers' keys
        for client in self.topology.peer_clients() {
            match client.keys().await {
                Ok(key_entries) => Self::get_latest_keys(&mut latest_keys, key_entries)?,
                Err(e) => {
                    return Err(DropletError::PeerError(e));
                } // We can't return an inconsistent data here or
                  // recover from this failure, so we treat it fatal
            }
        }

        Ok(latest_keys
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
            // TODO: Add an option to enforce consistency with read patch
            // Handle local patch
            if db_to_patch == &self.topology.own_address {
                let _ = self
                    .db
                    .put(k, &newest.encode())
                    .map_err(|e| DropletError::ReadPatchError(Status::internal(format!("{e}"))));
                continue;
            }

            // Patch peers
            let Some(peer) = self.topology.get_peer(db_to_patch).map(|p| p.client) else {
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

    pub async fn topology_coordinated(
        &self,
    ) -> Result<(HashMap<String, TopologyView>, HashMap<String, String>), DropletError> {
        let mut topology: HashMap<String, TopologyView> = HashMap::new();
        let mut failures: HashMap<String, String> = HashMap::new();

        // Get Own Topology View
        topology.insert(
            self.topology.own_address.to_string(),
            TopologyView {
                peers: self
                    .topology
                    .peer_addresses()
                    .iter()
                    .map(|addr| addr.to_string())
                    .collect(),
            },
        );

        // Poll Peers for their Views
        for (peer_addr, peer) in self.topology.get_peers() {
            match peer.client.peers().await {
                Ok(peers) => {
                    topology.insert(
                        peer_addr.to_string(),
                        TopologyView {
                            peers: peers.iter().map(|addr| addr.to_string()).collect(),
                        },
                    );
                }
                Err(e) => {
                    failures.insert(peer_addr.to_string(), String::from(e.message()));
                    continue;
                }
            };
        }

        Ok((topology, failures))
    }

    pub fn anti_entropy_digest_internal(
        &self,
        source_addr: String,
    ) -> Result<AntiEntropyDigest, DropletError> {
        let mut tree = MerkleSearchTree::default();
        let source_addr: SocketAddr = source_addr.parse().map_err(|e| {
            DropletError::RpcDecodeError(RpcDecodeError::InvalidSocketAddressFormat(e))
        })?;

        // Gather all of the keys this Droplet owns
        // Any sort of engine failure should be treated fatal for this section.
        // Missing values are omited - coordinator will take of conflict resolution.
        for key in self.db.keys() {
            if self
                .topology
                .get_shards_for_key(&key)?
                .contains(&source_addr)
                && let Some(bytes) = self
                    .db
                    .get(&key)
                    .map_err(|e| DropletError::EngineFailure(Status::internal(e.to_string())))?
            {
                let header = ClusterDataEnvelopeHeader::decode(&bytes)?;
                tree.upsert(key, &header);
            }
        }

        let root_hash = tree.root_hash().as_bytes().to_vec();

        let pages = tree
            .serialise_page_ranges()
            .ok_or(DropletError::MerkleTreeNeedsRehash)?;

        Ok(AntiEntropyDigest::new(root_hash, pages))
    }

    pub fn anti_entropy_range_scan_internal(
        &self,
        source_addr: String,
        ranges: Vec<RpcScanRange>,
    ) -> Result<Vec<KeyValueEntry>, DropletError> {
        let source_addr: SocketAddr = source_addr.parse().map_err(|e| {
            DropletError::RpcDecodeError(RpcDecodeError::InvalidSocketAddressFormat(e))
        })?;
        // TODO: Clean up conversions
        let mut scanned: HashMap<Vec<u8>, KeyValueEntry> = HashMap::default();

        for key in self.db.keys() {
            if !self
                .topology
                .get_shards_for_key(&key)?
                .contains(&source_addr)
            {
                continue;
            }

            let key = key.into_vec();
            for range in ranges.iter() {
                if range.key_start_bound <= key && key <= range.key_end_bound {
                    if let Some(bytes) = self
                        .db
                        .get(&key)
                        .map_err(|e| DropletError::EngineFailure(Status::internal(e.to_string())))?
                        && !scanned.contains_key(&key)
                    {
                        scanned.insert(
                            key.clone(),
                            KeyValueEntry {
                                key: key.clone(),
                                value: bytes.into_vec(),
                            },
                        );
                    };
                }
            }
        }

        Ok(scanned.into_values().collect())
    }
}
