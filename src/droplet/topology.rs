use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::RwLock,
};

use bitcask::KeyValueDatabase;
use tonic::transport::Channel;

use crate::{
    droplet::client::DropletInternalServiceClientWrapper,
    error::DropletError,
    options::{ClusterOptions, DEFAULT_GRACE_PINGS, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION},
    ring::HashRing,
};

pub type ClusterTopologyView = Vec<SocketAddr>;
pub struct ClusterTopology {
    pub inner: HashMap<SocketAddr, ClusterTopologyView>,
}

impl ClusterTopology {
    pub fn into_inner(&self) -> HashMap<SocketAddr, ClusterTopologyView> {
        self.inner.clone()
    }

    pub fn union_set(&self) -> HashSet<SocketAddr> {
        let mut union_set = HashSet::new();
        for (src, view) in self.inner.iter() {
            union_set.insert(*src);
            view.iter().for_each(|peer| {
                union_set.insert(*peer);
            });
        }

        union_set
    }
}

impl From<HashMap<SocketAddr, ClusterTopologyView>> for ClusterTopology {
    fn from(value: HashMap<SocketAddr, ClusterTopologyView>) -> Self {
        Self { inner: value }
    }
}

// Internal Topology used by every Droplet
pub struct DropletTopology<C = Channel> {
    pub n_replicas: usize,
    pub startup_grace_pings: usize,
    pub max_pings_before_evict: usize,

    pub own_address: SocketAddr,
    inner: RwLock<DropletTopologyInner<C>>,
}

pub struct DropletTopologyInner<C = Channel> {
    ring: HashRing<SocketAddr>,
    peers: HashMap<SocketAddr, DropletPeer<C>>,
}

impl Default for DropletTopologyInner {
    fn default() -> Self {
        Self {
            ring: Default::default(),
            peers: Default::default(),
        }
    }
}

impl DropletTopologyInner {
    pub fn new(vnodes: usize) -> Self {
        Self {
            ring: HashRing::new(vnodes),
            peers: HashMap::new(),
        }
    }
}

impl DropletTopology {
    pub fn with_options<DB: KeyValueDatabase>(
        options: &ClusterOptions<DB>,
        addr: &SocketAddr,
    ) -> Self {
        let mut inner = DropletTopologyInner::new(options.vnodes_per_shard);
        inner.ring.add_node(*addr);

        Self {
            n_replicas: options.quorum.n_replicas,
            startup_grace_pings: options.heartbeat.startup_grace_pings,
            max_pings_before_evict: options.heartbeat.max_pings_before_evict,

            own_address: *addr,
            inner: RwLock::new(inner),
        }
    }

    // For unit tests only
    pub fn new(n_replicas: usize, vnodes_per_shard: usize, addr: &SocketAddr) -> Self {
        Self {
            n_replicas,
            startup_grace_pings: DEFAULT_GRACE_PINGS,
            max_pings_before_evict: DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION,

            own_address: *addr,
            inner: RwLock::new(DropletTopologyInner::new(vnodes_per_shard)),
        }
    }

    pub fn add_peer(&self, addr: &SocketAddr) {
        let mut inner = self.inner.write().unwrap();

        if inner.ring.contains(addr) {
            return;
        }

        inner.ring.add_node(*addr);
        inner
            .peers
            .insert(*addr, DropletPeer::new(addr, self.startup_grace_pings));
    }

    pub fn evict_peer(&self, addr: &SocketAddr) {
        let mut inner = self.inner.write().unwrap();
        inner.ring.remove_node(addr);
        let _ = inner.peers.remove(addr);
    }

    pub fn update_peer_state(&self, addr: &SocketAddr, ping_ok: bool) -> Option<PeerState> {
        let mut inner = self.inner.write().unwrap();
        if let Some(p) = inner.peers.get_mut(addr) {
            return Some(p.update_state(ping_ok, self.max_pings_before_evict));
        }

        None
    }

    pub fn get_peers(&self) -> HashMap<SocketAddr, DropletPeer> {
        self.inner.read().unwrap().peers.clone()
    }

    pub fn peer_addresses(&self) -> Vec<SocketAddr> {
        self.inner.read().unwrap().peers.keys().cloned().collect()
    }

    pub fn peer_clients(&self) -> Vec<DropletInternalServiceClientWrapper> {
        self.inner
            .read()
            .unwrap()
            .peers
            .values()
            .map(|peer| peer.client.clone())
            .collect()
    }

    pub fn get_peer(&self, addr: &SocketAddr) -> Option<DropletPeer> {
        self.inner.read().unwrap().peers.get(addr).cloned()
    }

    pub fn get_shards_for_key(&self, k: &[u8]) -> Result<Vec<SocketAddr>, DropletError> {
        self.inner
            .read()
            .unwrap()
            .ring
            .get_node_replicated(&k, self.n_replicas)
            .ok_or(DropletError::EmptyCluster)
    }

    pub fn contains_peer(&self, peer: &SocketAddr) -> bool {
        self.inner.read().unwrap().peers.contains_key(peer)
    }

    pub fn len(&self) -> usize {
        let inner = self.inner.read().unwrap();
        inner.ring.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone)]
pub struct DropletPeer<C = Channel> {
    pub client: DropletInternalServiceClientWrapper<C>,
    pub state: PeerState,
}

impl DropletPeer {
    pub fn default(addr: &SocketAddr) -> Self {
        Self {
            client: DropletInternalServiceClientWrapper::connect_lazy(addr).unwrap(),
            state: PeerState::StartupGrace(DEFAULT_GRACE_PINGS),
        }
    }

    pub fn new(addr: &SocketAddr, startup_grace_pings: usize) -> Self {
        Self {
            client: DropletInternalServiceClientWrapper::connect_lazy(addr).unwrap(),
            state: PeerState::StartupGrace(startup_grace_pings),
        }
    }

    pub fn update_state(
        &mut self,
        ping_ok: bool,
        max_missed_pings_before_eviction: usize,
    ) -> PeerState {
        self.state = match (ping_ok, self.state.clone()) {
            (true, PeerState::Dead) => PeerState::Dead, // TODO: Re-add the node
            // into the cluster
            (true, _) => PeerState::Ok,
            (false, PeerState::StartupGrace(n)) => {
                if n > 0 {
                    PeerState::StartupGrace(n - 1)
                } else if max_missed_pings_before_eviction == 0 {
                    PeerState::Dead
                } else {
                    PeerState::MissedPing(1)
                }
            }
            (false, PeerState::Ok) => PeerState::MissedPing(1),
            (false, PeerState::MissedPing(n)) => {
                if n < max_missed_pings_before_eviction {
                    PeerState::MissedPing(n + 1)
                } else {
                    PeerState::Dead
                }
            }
            (false, PeerState::Dead) => PeerState::Dead,
        };

        self.state.clone()
    }
}

#[derive(Debug, Clone)]
pub enum PeerState {
    StartupGrace(usize),
    Ok,
    MissedPing(usize),
    Dead,
}

#[cfg(test)]
mod droplet_peer {
    use bitcask::BitcaskInstance;

    use crate::{
        droplet::{
            coordinator::Droplet,
            topology::{DEFAULT_GRACE_PINGS, DropletPeer, PeerState},
        },
        options::{
            ClusterHeartbeat, ClusterOptions, ClusterQuorum,
            DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION, HeartbeatFailAction,
        },
    };

    #[tokio::test]
    async fn new() {
        let dir = tempfile::tempdir().unwrap();
        let options = ClusterOptions::default()
            .quorum(
                ClusterQuorum::default()
                    .n_replicas(1)
                    .r_quorum(1)
                    .w_quorum(1),
            )
            .sharding_factor(1)
            .heartbeat(ClusterHeartbeat::default().fail_action(HeartbeatFailAction::Ignore));
        let addr = "[::1]:50051".parse().unwrap();

        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(1, dir.path(), options, &addr, &[]).unwrap();

        let _handle = droplet_server.run();

        let peer = DropletPeer::default(&addr);

        assert!(peer.client.ping().await.is_ok());
        assert!(matches!(
            peer.state,
            PeerState::StartupGrace(DEFAULT_GRACE_PINGS)
        ));
    }

    #[tokio::test]
    async fn state_transition_lifecycle() {
        let mut peer = DropletPeer::default(&"[::1]:50051".parse().unwrap());

        // Peer starts with a single grace ping
        assert!(matches!(
            peer.state,
            PeerState::StartupGrace(DEFAULT_GRACE_PINGS)
        ));

        // Peer didn't reply to the first grace ping
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::StartupGrace(0)));

        // Peer didn't reply to the final grace ping -> suspect
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::MissedPing(1)));

        // Reset back to final grace
        peer.state = PeerState::StartupGrace(0);

        // Per replied on the second grace ping -> mark healthy
        peer.update_state(true, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::Ok));

        // Next missed ping marks it suspect,
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::MissedPing(1)));

        // Peer replies again -> mark healthy
        peer.update_state(true, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::Ok));

        // Peer stops replying -> suspect
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::MissedPing(1)));
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::MissedPing(2)));
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::MissedPing(3)));

        // On the fourth failed ping, it is marked dead
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::Dead));
        peer.update_state(false, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::Dead));

        // TODO: For now we don't allow revival of a peer
        peer.update_state(true, DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION);
        assert!(matches!(peer.state, PeerState::Dead));
    }
}

#[cfg(test)]
mod droplet_topology {
    use bitcask::BitcaskInstance;
    use tempfile::TempDir;

    use crate::{
        cluster::DropletHandle,
        droplet::{coordinator::Droplet, topology::DropletTopology},
        error::DropletError,
        options::{
            ClusterHeartbeat, ClusterOptions, ClusterQuorum, DEFAULT_VNODES_PER_SHARD,
            HeartbeatFailAction,
        },
    };

    fn setup() -> (TempDir, DropletTopology, Vec<DropletHandle>) {
        let dir = tempfile::tempdir().unwrap();
        let options = ClusterOptions::default()
            .quorum(
                ClusterQuorum::default()
                    .n_replicas(3)
                    .r_quorum(2)
                    .w_quorum(2),
            )
            .sharding_factor(3)
            .heartbeat(ClusterHeartbeat::default().fail_action(HeartbeatFailAction::Ignore));

        let addresses = vec![
            "[::1]:50051".parse().unwrap(),
            "[::1]:50052".parse().unwrap(),
            "[::1]:50053".parse().unwrap(),
        ];

        let topology = DropletTopology::new(2, DEFAULT_VNODES_PER_SHARD, &addresses[0]);
        assert!(topology.is_empty());

        let mut handles = Vec::new();

        for addr in addresses.iter() {
            let mut dir = dir.path().to_path_buf();
            dir.push(addr.to_string());
            let droplet_server: Droplet<BitcaskInstance> =
                Droplet::new(1, &dir, options.clone(), addr, &addresses).unwrap();

            handles.push(droplet_server.run());
            topology.add_peer(addr);
        }

        (dir, topology, handles)
    }

    #[tokio::test]
    async fn new() {
        let topology =
            DropletTopology::new(1, DEFAULT_VNODES_PER_SHARD, &"[::1]:50051".parse().unwrap());

        assert_eq!(topology.n_replicas, 1);
        assert_eq!(topology.own_address, "[::1]:50051".parse().unwrap());
        assert!(topology.is_empty());
    }

    #[tokio::test]
    async fn populate_evict() {
        let (_dir, topology, _handles) = setup();

        {
            let inner = topology.inner.read().unwrap();
            assert_eq!(inner.ring.len(), 3);
            assert_eq!(inner.peers.len(), 3);
        }
        assert_eq!(topology.len(), 3);

        for client in topology.peer_clients() {
            assert!(client.ping().await.is_ok());
        }

        for addr in topology.peer_addresses() {
            assert!(
                topology
                    .get_peer(&addr)
                    .unwrap()
                    .client
                    .ping()
                    .await
                    .is_ok()
            );
        }

        for (i, addr) in topology.peer_addresses().iter().enumerate() {
            topology.evict_peer(addr);
            assert_eq!(topology.len(), 3 - (i + 1));
        }
    }

    #[tokio::test]
    async fn update_peer_state() {
        let topology =
            DropletTopology::new(2, DEFAULT_VNODES_PER_SHARD, &"[::1]:50051".parse().unwrap());
        topology.add_peer(&"[::1]:50051".parse().unwrap());
        topology.add_peer(&"[::1]:50052".parse().unwrap());
        topology.add_peer(&"[::1]:50053".parse().unwrap());

        for addr in topology.peer_addresses() {
            assert!(matches!(
                topology.get_peer(&addr).unwrap().state,
                crate::droplet::topology::PeerState::StartupGrace(1)
            ));

            topology.update_peer_state(&addr, true);

            assert!(matches!(
                topology.get_peer(&addr).unwrap().state,
                crate::droplet::topology::PeerState::Ok
            ));

            topology.update_peer_state(&addr, false);

            assert!(matches!(
                topology.get_peer(&addr).unwrap().state,
                crate::droplet::topology::PeerState::MissedPing(1)
            ));
        }
    }

    #[tokio::test]
    async fn get_shards_for_key() {
        let topology =
            DropletTopology::new(2, DEFAULT_VNODES_PER_SHARD, &"[::1]:50051".parse().unwrap());
        topology.add_peer(&"[::1]:50051".parse().unwrap());
        topology.add_peer(&"[::1]:50052".parse().unwrap());

        assert_eq!(
            topology
                .get_shards_for_key(&44u32.to_be_bytes())
                .unwrap()
                .len(),
            2
        );

        let topology =
            DropletTopology::new(2, DEFAULT_VNODES_PER_SHARD, &"[::1]:50051".parse().unwrap());
        assert!(matches!(
            topology.get_shards_for_key(&44u32.to_be_bytes()),
            Err(DropletError::EmptyCluster)
        ));
    }
}
