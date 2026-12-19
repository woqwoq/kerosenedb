use std::time::Duration;

use bitcask::KeyValueDatabase;

use crate::{
    droplet::transport_types::options_response::{
        RpcClusterQuorum,
        rpc_cluster_heartbeat::{
            RpcHeartbeatFailAction, RpcHeartbeatFrequency, RpcHeartbeatFrequencyType,
        },
    },
    error::InvalidOptionError,
};

pub const DEFAULT_SHARDING_FACTOR: usize = 5;
pub const DEFAULT_REPLICATION_FACTOR: usize = 3;
pub const DEFAULT_VNODES_PER_SHARD: usize = 3;

// Suspect lifecycle model options
pub const DEFAULT_GRACE_PINGS: usize = 1;
pub const DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION: usize = 3;

pub struct ClusterOptions<DB: KeyValueDatabase> {
    pub sharding_factor: usize,
    pub vnodes_per_shard: usize,
    pub quorum: ClusterQuorum,
    pub heartbeat: ClusterHeartbeat,
    pub node_options: DB::Options,
}

impl<DB: KeyValueDatabase> Default for ClusterOptions<DB> {
    fn default() -> Self {
        Self {
            sharding_factor: DEFAULT_SHARDING_FACTOR,
            vnodes_per_shard: DEFAULT_VNODES_PER_SHARD,
            quorum: ClusterQuorum::default(),
            heartbeat: ClusterHeartbeat::default(),
            node_options: DB::Options::default(),
        }
    }
}

impl<DB: KeyValueDatabase> Clone for ClusterOptions<DB> {
    fn clone(&self) -> Self {
        Self {
            sharding_factor: self.sharding_factor,
            vnodes_per_shard: self.vnodes_per_shard,
            quorum: self.quorum.clone(),
            heartbeat: self.heartbeat.clone(),
            node_options: self.node_options.clone(),
        }
    }
}

impl<DB: KeyValueDatabase> ClusterOptions<DB> {
    pub fn validate(&self) -> Result<(), InvalidOptionError> {
        if self.sharding_factor == 0 {
            return Err(InvalidOptionError::NonZeroField(String::from(
                "sharding_factor",
            )));
        }

        if self.vnodes_per_shard == 0 {
            return Err(InvalidOptionError::NonZeroField(String::from(
                "vnodes_per_shard",
            )));
        }

        self.quorum.validate()?;
        self.heartbeat.validate()?;

        Ok(())
    }

    pub fn sharding_factor(mut self, new: usize) -> Self {
        self.sharding_factor = new;
        self
    }

    pub fn vnodes_per_shard(mut self, new: usize) -> Self {
        self.vnodes_per_shard = new;
        self
    }

    pub fn quorum(mut self, new: ClusterQuorum) -> Self {
        self.quorum = new;
        self
    }

    pub fn heartbeat(mut self, new: ClusterHeartbeat) -> Self {
        self.heartbeat = new;
        self
    }

    pub fn node_options(mut self, new: DB::Options) -> Self {
        self.node_options = new;
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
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

impl Into<RpcClusterQuorum> for ClusterQuorum {
    fn into(self) -> RpcClusterQuorum {
        RpcClusterQuorum {
            n_replicas: self.n_replicas as u32,
            w_quorum: self.w_quorum as u32,
            r_quorum: self.w_quorum as u32,
        }
    }
}

impl Into<ClusterQuorum> for RpcClusterQuorum {
    fn into(self) -> ClusterQuorum {
        ClusterQuorum {
            n_replicas: self.n_replicas as usize,
            w_quorum: self.w_quorum as usize,
            r_quorum: self.w_quorum as usize,
        }
    }
}

impl ClusterQuorum {
    pub fn validate(&self) -> Result<(), InvalidOptionError> {
        if self.n_replicas == 0 {
            return Err(InvalidOptionError::NonZeroField(String::from("n_replicas")));
        }

        if self.r_quorum == 0 {
            return Err(InvalidOptionError::NonZeroField(String::from("r_quorum")));
        }

        if self.w_quorum == 0 {
            return Err(InvalidOptionError::NonZeroField(String::from("w_quorum")));
        }

        // Read/Write Overlap Invariant: R + W > N
        if self.r_quorum + self.w_quorum <= self.n_replicas {
            return Err(InvalidOptionError::GreaterThanField(
                String::from("r_quorum and w_quorum"),
                String::from("n_replias"),
            ));
        }
        Ok(())
    }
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

#[derive(Clone, Debug, Default, PartialEq)]
pub enum HeartbeatFrequency {
    #[default]
    Never,
    EveryDuration(Duration),
    RandomMillis {
        start: u64,
        end: u64,
    },
}

impl Into<RpcHeartbeatFrequency> for HeartbeatFrequency {
    fn into(self) -> RpcHeartbeatFrequency {
        match self {
            Self::Never => RpcHeartbeatFrequency {
                ftype: RpcHeartbeatFrequencyType::Never.into(),
                every_nanos: None,
                random_millis_start: None,
                random_millis_end: None,
            },
            // TODO: Protobuf doesn't easily support 128bit uint for nanos - find a workaround
            Self::EveryDuration(duration) => RpcHeartbeatFrequency {
                ftype: RpcHeartbeatFrequencyType::EveryDuration.into(),
                every_nanos: Some(duration.as_nanos() as u64),
                random_millis_start: None,
                random_millis_end: None,
            },
            Self::RandomMillis { start, end } => RpcHeartbeatFrequency {
                ftype: RpcHeartbeatFrequencyType::RandomMillis.into(),
                every_nanos: None,
                random_millis_start: Some(start),
                random_millis_end: Some(end),
            },
        }
    }
}

impl Into<HeartbeatFrequency> for RpcHeartbeatFrequency {
    fn into(self) -> HeartbeatFrequency {
        match self.ftype.try_into().unwrap() {
            RpcHeartbeatFrequencyType::Never => HeartbeatFrequency::Never,
            RpcHeartbeatFrequencyType::EveryDuration => {
                if let Some(duration) = self.every_nanos {
                    HeartbeatFrequency::EveryDuration(Duration::from_nanos(duration))
                } else {
                    HeartbeatFrequency::Never
                }
            }
            RpcHeartbeatFrequencyType::RandomMillis => {
                if let Some(start) = self.random_millis_start
                    && let Some(end) = self.random_millis_end
                {
                    HeartbeatFrequency::RandomMillis { start, end }
                } else {
                    HeartbeatFrequency::Never
                }
            }
        }
    }
}

impl From<HeartbeatFrequency> for Duration {
    fn from(value: HeartbeatFrequency) -> Self {
        match value {
            HeartbeatFrequency::Never => Duration::MAX,
            HeartbeatFrequency::EveryDuration(d) => d,
            HeartbeatFrequency::RandomMillis { start, end } => {
                Duration::from_millis(rand::random_range(start..end))
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum HeartbeatFailAction {
    #[default]
    Ignore = 0,
    Failfast = 1,
    Suspect = 2,
}

impl Into<HeartbeatFailAction> for RpcHeartbeatFailAction {
    fn into(self) -> HeartbeatFailAction {
        match self {
            RpcHeartbeatFailAction::Ignore => HeartbeatFailAction::Ignore,
            RpcHeartbeatFailAction::Failfast => HeartbeatFailAction::Failfast,
            RpcHeartbeatFailAction::Suspect => HeartbeatFailAction::Suspect,
        }
    }
}

impl Into<RpcHeartbeatFailAction> for HeartbeatFailAction {
    fn into(self) -> RpcHeartbeatFailAction {
        match self {
            HeartbeatFailAction::Ignore => RpcHeartbeatFailAction::Ignore,
            HeartbeatFailAction::Failfast => RpcHeartbeatFailAction::Failfast,
            HeartbeatFailAction::Suspect => RpcHeartbeatFailAction::Suspect,
        }
    }
}

#[derive(Clone)]
pub struct ClusterHeartbeat {
    pub frequency: HeartbeatFrequency,
    pub fail_action: HeartbeatFailAction,
    pub startup_grace_pings: usize,
    pub max_pings_before_evict: usize,
}

impl Default for ClusterHeartbeat {
    fn default() -> Self {
        Self {
            frequency: Default::default(),
            fail_action: Default::default(),
            startup_grace_pings: DEFAULT_GRACE_PINGS,
            max_pings_before_evict: DEFAULT_MAX_MISSED_PINGS_BEFORE_EVICTION,
        }
    }
}

impl ClusterHeartbeat {
    pub fn validate(&self) -> Result<(), InvalidOptionError> {
        if let HeartbeatFrequency::RandomMillis { start, end } = self.frequency
            && start >= end
        {
            return Err(InvalidOptionError::GreaterThanField(
                String::from("end"),
                String::from("start"),
            ));
        }

        Ok(())
    }

    pub fn frequency(mut self, new: HeartbeatFrequency) -> Self {
        self.frequency = new;
        self
    }

    pub fn fail_action(mut self, new: HeartbeatFailAction) -> Self {
        self.fail_action = new;
        self
    }

    pub fn startup_grace_pings(mut self, new: usize) -> Self {
        self.startup_grace_pings = new;
        self
    }

    pub fn max_pings_before_evict(mut self, new: usize) -> Self {
        self.max_pings_before_evict = new;
        self
    }
}

#[cfg(test)]
mod validate {

    use bitcask::BitcaskInstance;

    use crate::{
        error::InvalidOptionError,
        options::{ClusterHeartbeat, ClusterOptions, ClusterQuorum, HeartbeatFrequency},
    };

    #[test]
    fn cluster_heartbeat() {
        assert!(ClusterHeartbeat::default().validate().is_ok());

        // Allow zero grace pings and missed pings before evict.
        assert!(
            ClusterHeartbeat::default()
                .startup_grace_pings(0)
                .max_pings_before_evict(0)
                .validate()
                .is_ok()
        );

        // Not allow negative range
        assert!(matches!(
            ClusterHeartbeat::default()
                .frequency(HeartbeatFrequency::RandomMillis { start: 2, end: 1 })
                .validate(),
            Err(InvalidOptionError::GreaterThanField(_, _))
        ));
    }

    #[test]
    fn cluster_quorum() {
        assert!(ClusterQuorum::default().validate().is_ok());

        // Forbid zeros anywhere
        assert!(matches!(
            ClusterQuorum::default().n_replicas(0).validate(),
            Err(InvalidOptionError::NonZeroField(_))
        ));

        assert!(matches!(
            ClusterQuorum::default().r_quorum(0).validate(),
            Err(InvalidOptionError::NonZeroField(_))
        ));

        assert!(matches!(
            ClusterQuorum::default().w_quorum(0).validate(),
            Err(InvalidOptionError::NonZeroField(_))
        ));

        // Enforce a minumum RW overlap
        assert!(matches!(
            ClusterQuorum::default()
                .n_replicas(5)
                .r_quorum(1)
                .w_quorum(1)
                .validate(),
            Err(InvalidOptionError::GreaterThanField(_, _))
        ));
    }

    #[test]
    fn cluster_options() {
        assert!(
            ClusterOptions::<BitcaskInstance>::default()
                .validate()
                .is_ok()
        );

        // Forbid zeros
        assert!(matches!(
            ClusterOptions::<BitcaskInstance>::default()
                .sharding_factor(0)
                .validate(),
            Err(InvalidOptionError::NonZeroField(_))
        ));

        assert!(matches!(
            ClusterOptions::<BitcaskInstance>::default()
                .vnodes_per_shard(0)
                .validate(),
            Err(InvalidOptionError::NonZeroField(_))
        ));
    }
}

#[cfg(test)]
mod rpc_options {
    use std::time::Duration;

    use crate::{
        droplet::transport_types::options_response::{
            RpcClusterQuorum,
            rpc_cluster_heartbeat::{
                RpcHeartbeatFailAction, RpcHeartbeatFrequency, RpcHeartbeatFrequencyType,
            },
        },
        options::{ClusterQuorum, HeartbeatFailAction, HeartbeatFrequency},
    };

    #[test]
    fn quorum_rt() {
        let q = ClusterQuorum::default();
        let rpc_q: RpcClusterQuorum = q.clone().into();

        assert_eq!(rpc_q.n_replicas as usize, q.n_replicas);
        assert_eq!(rpc_q.r_quorum as usize, q.r_quorum);
        assert_eq!(rpc_q.w_quorum as usize, q.w_quorum);

        assert_eq!(q, rpc_q.into());
        assert_eq!(q, rpc_q.into());
    }

    #[test]
    fn heartbeat_frequency() {
        // HeartbeatFrequency::Never
        let never = HeartbeatFrequency::Never;
        let rpc_never: RpcHeartbeatFrequency = never.clone().into();

        assert!(matches!(
            rpc_never.ftype.try_into().unwrap(),
            RpcHeartbeatFrequencyType::Never
        ));
        assert!(rpc_never.every_nanos.is_none());
        assert!(rpc_never.random_millis_start.is_none());
        assert!(rpc_never.random_millis_end.is_none());

        // Round-Trip
        assert_eq!(never, rpc_never.into());

        // HeartbeatFrequency::EveryDuration
        let every = HeartbeatFrequency::EveryDuration(Duration::from_millis(44));
        let rpc_every: RpcHeartbeatFrequency = every.clone().into();

        assert!(matches!(
            rpc_every.ftype.try_into().unwrap(),
            RpcHeartbeatFrequencyType::EveryDuration
        ));
        println!("{:?}", rpc_every.every_nanos);
        assert!(matches!(rpc_every.every_nanos, Some(44000000)));
        assert!(rpc_every.random_millis_start.is_none());
        assert!(rpc_every.random_millis_end.is_none());

        // Round-Trip
        assert_eq!(every, rpc_every.into());

        // HeartbeatFrequency::RandomMillis
        let random = HeartbeatFrequency::RandomMillis { start: 1, end: 44 };
        let rpc_random: RpcHeartbeatFrequency = random.clone().into();

        assert!(matches!(
            rpc_random.ftype.try_into().unwrap(),
            RpcHeartbeatFrequencyType::RandomMillis
        ));
        assert!(rpc_random.every_nanos.is_none());
        assert!(matches!(rpc_random.random_millis_start, Some(1)));
        assert!(matches!(rpc_random.random_millis_end, Some(44)));

        // Round-Trip
        assert_eq!(random, rpc_random.into());
    }

    #[test]
    fn heartbeat_fail_action() {
        let ignore = HeartbeatFailAction::Ignore;
        let rpc_ignore: RpcHeartbeatFailAction = ignore.clone().into();
        assert_eq!(ignore, rpc_ignore.into());

        let failfast = HeartbeatFailAction::Failfast;
        let rpc_failfast: RpcHeartbeatFailAction = failfast.clone().into();
        assert_eq!(failfast, rpc_failfast.into());

        let suspect = HeartbeatFailAction::Suspect;
        let rpc_suspect: RpcHeartbeatFailAction = suspect.clone().into();
        assert_eq!(suspect, rpc_suspect.into());
    }
}
