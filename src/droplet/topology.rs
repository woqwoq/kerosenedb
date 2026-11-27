use std::net::SocketAddr;

use tonic::transport::Channel;

use crate::droplet::client::DropletInternalServiceClientWrapper;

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
}
