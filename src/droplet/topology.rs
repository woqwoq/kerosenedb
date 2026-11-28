use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, RwLock},
};

use tonic::transport::Channel;

use crate::{
    droplet::client::DropletInternalServiceClientWrapper, error::DropletError, ring::HashRing,
};

const DEFAULT_GRACE_PINGS: usize = 1;
const DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION: usize = 3;

pub struct DropletTopology<C = Channel> {
    pub n_replicas: usize,
    pub own_address: SocketAddr,
    inner: Arc<RwLock<DropletTopologyInner<C>>>,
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
    fn add_peer(&mut self, addr: &SocketAddr) {
        self.ring.add_node(*addr);
        self.peers.insert(*addr, DropletPeer::new(addr));
    }

    fn evict_peer(&mut self, addr: &SocketAddr) {
        self.ring.remove_node(addr);
        let _ = self.peers.remove(addr);
    }

    fn update_peer_state(&mut self, addr: &SocketAddr, ping_ok: bool) {
        if let Some(p) = self.peers.get_mut(addr) {
            p.update_state(ping_ok);
        }
    }

    fn get_all_peer_addresses(&self) -> Vec<SocketAddr> {
        self.peers.keys().cloned().collect()
    }

    fn get_all_peer_clients(&self) -> Vec<DropletInternalServiceClientWrapper> {
        self.peers
            .values()
            .map(|peer| peer.client.clone())
            .collect()
    }

    fn get_peer_client(&self, addr: &SocketAddr) -> Option<DropletInternalServiceClientWrapper> {
        self.peers.get(addr).map(|peer| peer.client.clone())
    }

    fn get_shards_for_key(
        &self,
        k: &[u8],
        n_replicas: usize,
    ) -> Result<Vec<SocketAddr>, DropletError> {
        self.ring
            .get_node_replicated(&k, n_replicas)
            .ok_or(DropletError::EmptyCluster)
    }
}

impl DropletTopology {
    pub fn new(n_replicas: usize, addr: &SocketAddr) -> Self {
        Self {
            n_replicas,
            own_address: *addr,
            inner: Arc::new(RwLock::new(DropletTopologyInner::default())),
        }
    }

    pub fn add_peer(&self, addr: &SocketAddr) {
        self.inner.write().unwrap().add_peer(addr);
    }

    pub fn evict_peer(&self, addr: &SocketAddr) {
        self.inner.write().unwrap().evict_peer(addr);
    }

    pub fn update_peer_state(&self, addr: &SocketAddr, ping_ok: bool) {
        self.inner.write().unwrap().update_peer_state(addr, ping_ok);
    }

    pub fn get_all_peer_addresses(&self) -> Vec<SocketAddr> {
        self.inner.read().unwrap().get_all_peer_addresses()
    }

    pub fn get_all_peer_clients(&self) -> Vec<DropletInternalServiceClientWrapper> {
        self.inner.read().unwrap().get_all_peer_clients()
    }

    pub fn get_peer_client(
        &self,
        addr: &SocketAddr,
    ) -> Option<DropletInternalServiceClientWrapper> {
        self.inner.read().unwrap().get_peer_client(addr)
    }

    pub fn get_shards_for_key(&self, k: &[u8]) -> Result<Vec<SocketAddr>, DropletError> {
        self.inner
            .read()
            .unwrap()
            .get_shards_for_key(k, self.n_replicas)
    }
}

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

#[cfg(test)]
mod test {
    mod droplet_peer {
        use bitcask::BitcaskInstance;

        use crate::{
            droplet::{
                coordinator::Droplet,
                topology::{DEFAULT_GRACE_PINGS, DropletPeer, PeerState},
            },
            options::{ClusterHeartbeat, ClusterOptions, ClusterQuorum, HeartbeatFailAction},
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

            let peer = DropletPeer::new(&addr);

            assert!(peer.client.ping().await.is_ok());
            assert!(matches!(
                peer.state,
                PeerState::StartupGrace(DEFAULT_GRACE_PINGS)
            ));
        }

        #[tokio::test]
        async fn state_transition_lifecycle() {
            let mut peer = DropletPeer::new(&"[::1]:50051".parse().unwrap());

            // Peer starts with a single grace ping
            assert!(matches!(
                peer.state,
                PeerState::StartupGrace(DEFAULT_GRACE_PINGS)
            ));

            // Peer didn't reply to the first grace ping
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::StartupGrace(0)));

            // Peer didn't reply to the final grace ping -> suspect
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::MissedPing(1)));

            // Reset back to final grace
            peer.state = PeerState::StartupGrace(0);

            // Per replied on the second grace ping -> mark healthy
            peer.update_state(true);
            assert!(matches!(peer.state, PeerState::Ok));

            // Next missed ping marks it suspect,
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::MissedPing(1)));

            // Peer replies again -> mark healthy
            peer.update_state(true);
            assert!(matches!(peer.state, PeerState::Ok));

            // Peer stops replying -> suspect
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::MissedPing(1)));
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::MissedPing(2)));
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::MissedPing(3)));

            // On the fourth failed ping, it is marked dead
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::Dead));
            peer.update_state(false);
            assert!(matches!(peer.state, PeerState::Dead));

            // TODO: For now we don't allow revival of a peer
            peer.update_state(true);
            assert!(matches!(peer.state, PeerState::Dead));
        }
    }

    mod droplet_topology {
        #[tokio::test]
        fn new() {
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
        }
    }
}
