use std::{collections::HashMap, time::Duration};

use bitcask::KeyValueDatabase;

use crate::{
    droplet::transport_types::{
        RpcFrequency,
        options_response::{
            RpcClusterOptions,
            rpc_cluster_options::{
                RpcClusterAntiEntropy, RpcClusterHeartbeat, RpcClusterQuorum,
                rpc_cluster_anti_entropy::RpcAntiEntropyFailAction,
                rpc_cluster_heartbeat::RpcHeartbeatFailAction,
            },
        },
        rpc_frequency::{EveryDuration, FrequencyInner, Never, RandomMillis},
    },
    error::{InvalidOptionError, RpcDecodeError},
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
    pub anti_entropy: ClusterAntiEntropy,
    pub node_options: DB::Options,
}

impl<DB: KeyValueDatabase> Default for ClusterOptions<DB> {
    fn default() -> Self {
        Self {
            sharding_factor: DEFAULT_SHARDING_FACTOR,
            vnodes_per_shard: DEFAULT_VNODES_PER_SHARD,
            quorum: ClusterQuorum::default(),
            heartbeat: ClusterHeartbeat::default(),
            anti_entropy: ClusterAntiEntropy::default(),
            node_options: DB::Options::default(),
        }
    }
}

impl<DB: KeyValueDatabase> TryFrom<RpcClusterOptions> for ClusterOptions<DB> {
    type Error = RpcDecodeError;

    fn try_from(value: RpcClusterOptions) -> Result<Self, Self::Error> {
        Ok(Self {
            sharding_factor: value.sharding_factor as usize,
            vnodes_per_shard: value.vnodes_per_shard as usize,
            quorum: ClusterQuorum::from(
                value
                    .quorum
                    .ok_or(RpcDecodeError::MissingField(String::from("quorum")))?,
            ),
            heartbeat: ClusterHeartbeat::try_from(
                value
                    .heartbeat
                    .ok_or(RpcDecodeError::MissingField(String::from("heartbeat")))?,
            )?,
            anti_entropy: ClusterAntiEntropy::try_from(
                value
                    .anti_entropy
                    .ok_or(RpcDecodeError::MissingField(String::from("anti_entropy")))?,
            )?,
            node_options: DB::Options::default(), // TODO: Figure out a way to deserialize into
                                                  // generic/get rid of the generic
        })
    }
}

impl<DB: KeyValueDatabase> From<ClusterOptions<DB>> for RpcClusterOptions {
    fn from(value: ClusterOptions<DB>) -> Self {
        RpcClusterOptions {
            sharding_factor: value.sharding_factor as u32,
            vnodes_per_shard: value.vnodes_per_shard as u32,
            quorum: Some(RpcClusterQuorum::from(value.quorum)),
            heartbeat: Some(RpcClusterHeartbeat::from(value.heartbeat)),
            anti_entropy: Some(RpcClusterAntiEntropy::from(value.anti_entropy)),
            node_options: HashMap::new(), // TODO: Properly serialize this - might replace to
                                          // serde deserialization into JSON as Node Options are
                                          // variable anyway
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
            anti_entropy: self.anti_entropy.clone(),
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
        self.anti_entropy.validate()?;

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

    pub fn anti_entropy(mut self, new: ClusterAntiEntropy) -> Self {
        self.anti_entropy = new;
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

impl From<ClusterQuorum> for RpcClusterQuorum {
    fn from(value: ClusterQuorum) -> Self {
        RpcClusterQuorum {
            n_replicas: value.n_replicas as u32,
            w_quorum: value.w_quorum as u32,
            r_quorum: value.r_quorum as u32,
        }
    }
}

impl From<RpcClusterQuorum> for ClusterQuorum {
    fn from(value: RpcClusterQuorum) -> Self {
        ClusterQuorum {
            n_replicas: value.n_replicas as usize,
            w_quorum: value.w_quorum as usize,
            r_quorum: value.r_quorum as usize,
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
pub enum Frequency {
    #[default]
    Never,
    EveryDuration(Duration),
    RandomMillis {
        start: u64,
        end: u64,
    },
}

impl TryFrom<RpcFrequency> for Frequency {
    type Error = RpcDecodeError;

    fn try_from(value: RpcFrequency) -> Result<Self, Self::Error> {
        match value.frequency_inner {
            Some(FrequencyInner::Never(_)) => Ok(Frequency::Never),
            Some(FrequencyInner::EveryDuration(duration)) => Ok(Frequency::EveryDuration(
                Duration::from_nanos(duration.nanos),
            )),
            Some(FrequencyInner::RandomMillis(duration)) => Ok(Frequency::RandomMillis {
                start: duration.start,
                end: duration.end,
            }),
            None => Err(RpcDecodeError::MissingField(String::from("frequency"))),
        }
    }
}

impl From<Frequency> for RpcFrequency {
    fn from(value: Frequency) -> Self {
        Self {
            frequency_inner: Some(match value {
                Frequency::Never => FrequencyInner::Never(Never::default()),
                Frequency::EveryDuration(duration) => {
                    FrequencyInner::EveryDuration(EveryDuration {
                        nanos: duration.as_nanos() as u64, // TODO: Protobuf doesn't support u128 out of the
                                                           // box - find workaround
                    })
                }
                Frequency::RandomMillis { start, end } => {
                    FrequencyInner::RandomMillis(RandomMillis { start, end })
                }
            }),
        }
    }
}

impl From<Frequency> for Duration {
    fn from(value: Frequency) -> Self {
        match value {
            Frequency::Never => Duration::MAX,
            Frequency::EveryDuration(d) => d,
            Frequency::RandomMillis { start, end } => {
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

impl From<RpcHeartbeatFailAction> for HeartbeatFailAction {
    fn from(value: RpcHeartbeatFailAction) -> Self {
        match value {
            RpcHeartbeatFailAction::Ignore => HeartbeatFailAction::Ignore,
            RpcHeartbeatFailAction::Failfast => HeartbeatFailAction::Failfast,
            RpcHeartbeatFailAction::Suspect => HeartbeatFailAction::Suspect,
        }
    }
}

impl From<HeartbeatFailAction> for RpcHeartbeatFailAction {
    fn from(value: HeartbeatFailAction) -> Self {
        match value {
            HeartbeatFailAction::Ignore => RpcHeartbeatFailAction::Ignore,
            HeartbeatFailAction::Failfast => RpcHeartbeatFailAction::Failfast,
            HeartbeatFailAction::Suspect => RpcHeartbeatFailAction::Suspect,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClusterHeartbeat {
    pub frequency: Frequency,
    pub fail_action: HeartbeatFailAction,
    pub startup_grace_pings: usize,
    pub max_pings_before_evict: usize,
}

impl TryFrom<RpcClusterHeartbeat> for ClusterHeartbeat {
    type Error = RpcDecodeError;

    // Errors when missing field or unexpected enum value
    fn try_from(value: RpcClusterHeartbeat) -> Result<Self, Self::Error> {
        Ok(Self {
            frequency: Frequency::try_from(
                value
                    .frequency
                    .ok_or(RpcDecodeError::MissingField(String::from("frequency")))?,
            )?,
            fail_action: HeartbeatFailAction::from(
                RpcHeartbeatFailAction::try_from(value.fail_action).map_err(|_| {
                    RpcDecodeError::UnexpectedEnumValue(
                        String::from("fail_action"),
                        value.fail_action,
                    )
                })?,
            ),
            startup_grace_pings: value.startup_grace_pings as usize,
            max_pings_before_evict: value.max_pings_before_evict as usize,
        })
    }
}

impl From<ClusterHeartbeat> for RpcClusterHeartbeat {
    fn from(value: ClusterHeartbeat) -> Self {
        Self {
            frequency: Some(RpcFrequency::from(value.frequency)),
            fail_action: value.fail_action as i32,
            startup_grace_pings: value.startup_grace_pings as u32,
            max_pings_before_evict: value.max_pings_before_evict as u32,
        }
    }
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
        if let Frequency::RandomMillis { start, end } = self.frequency
            && start >= end
        {
            return Err(InvalidOptionError::GreaterThanField(
                String::from("end"),
                String::from("start"),
            ));
        }

        Ok(())
    }

    pub fn frequency(mut self, new: Frequency) -> Self {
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

#[derive(Clone, Debug, Default, PartialEq)]
pub enum AntiEntropyFailAction {
    #[default]
    Ignore,
}

impl From<RpcAntiEntropyFailAction> for AntiEntropyFailAction {
    fn from(value: RpcAntiEntropyFailAction) -> Self {
        match value {
            RpcAntiEntropyFailAction::Ignore => AntiEntropyFailAction::Ignore,
        }
    }
}

impl From<AntiEntropyFailAction> for RpcAntiEntropyFailAction {
    fn from(value: AntiEntropyFailAction) -> Self {
        match value {
            AntiEntropyFailAction::Ignore => RpcAntiEntropyFailAction::Ignore,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClusterAntiEntropy {
    pub frequency: Frequency,
    pub fail_action: AntiEntropyFailAction,
}

impl TryFrom<RpcClusterAntiEntropy> for ClusterAntiEntropy {
    type Error = RpcDecodeError;

    // Errors when missing field or unexpected enum value
    fn try_from(value: RpcClusterAntiEntropy) -> Result<Self, Self::Error> {
        Ok(Self {
            frequency: Frequency::try_from(
                value
                    .frequency
                    .ok_or(RpcDecodeError::MissingField(String::from("frequency")))?,
            )?,
            fail_action: AntiEntropyFailAction::from(
                RpcAntiEntropyFailAction::try_from(value.fail_action).map_err(|_| {
                    RpcDecodeError::UnexpectedEnumValue(
                        String::from("fail_action"),
                        value.fail_action,
                    )
                })?,
            ),
        })
    }
}

impl From<ClusterAntiEntropy> for RpcClusterAntiEntropy {
    fn from(value: ClusterAntiEntropy) -> Self {
        Self {
            frequency: Some(RpcFrequency::from(value.frequency)),
            fail_action: value.fail_action as i32,
        }
    }
}

impl ClusterAntiEntropy {
    pub fn validate(&self) -> Result<(), InvalidOptionError> {
        if let Frequency::RandomMillis { start, end } = self.frequency
            && start >= end
        {
            return Err(InvalidOptionError::GreaterThanField(
                String::from("end"),
                String::from("start"),
            ));
        }

        Ok(())
    }

    pub fn frequency(mut self, new: Frequency) -> Self {
        self.frequency = new;
        self
    }

    pub fn fail_action(mut self, new: AntiEntropyFailAction) -> Self {
        self.fail_action = new;
        self
    }
}

#[cfg(test)]
mod validate {

    use bitcask::BitcaskInstance;

    use crate::{
        error::InvalidOptionError,
        options::{
            AntiEntropyFailAction, ClusterAntiEntropy, ClusterHeartbeat, ClusterOptions,
            ClusterQuorum, Frequency,
        },
    };

    #[test]
    fn cluster_anti_entropy() {
        assert!(ClusterAntiEntropy::default().validate().is_ok());

        // Not allow negative range
        assert!(matches!(
            ClusterAntiEntropy::default()
                .fail_action(AntiEntropyFailAction::Ignore)
                .frequency(Frequency::RandomMillis { start: 2, end: 1 })
                .validate(),
            Err(InvalidOptionError::GreaterThanField(_, _))
        ));
    }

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
                .frequency(Frequency::RandomMillis { start: 2, end: 1 })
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

    use bitcask::BitcaskInstance;

    use crate::{
        droplet::transport_types::{
            RpcFrequency,
            options_response::{
                RpcClusterOptions,
                rpc_cluster_options::{
                    RpcClusterAntiEntropy, RpcClusterHeartbeat, RpcClusterQuorum,
                    rpc_cluster_anti_entropy::RpcAntiEntropyFailAction,
                    rpc_cluster_heartbeat::RpcHeartbeatFailAction,
                },
            },
        },
        error::RpcDecodeError,
        options::{
            AntiEntropyFailAction, ClusterAntiEntropy, ClusterHeartbeat, ClusterOptions,
            ClusterQuorum, Frequency, HeartbeatFailAction,
        },
    };

    #[test]
    fn quorum_rt() {
        let q = ClusterQuorum::default();
        let rpc_q: RpcClusterQuorum = q.clone().into();

        assert_eq!(rpc_q.n_replicas as usize, q.n_replicas);
        assert_eq!(rpc_q.r_quorum as usize, q.r_quorum);
        assert_eq!(rpc_q.w_quorum as usize, q.w_quorum);

        assert_eq!(q, rpc_q.into());
        assert_eq!(rpc_q, q.into());
    }

    #[test]
    fn frequency() {
        // HeartbeatFrequency::Never
        let never = Frequency::Never;
        let rpc_never: RpcFrequency = never.clone().into();
        assert_eq!(never, rpc_never.try_into().unwrap());

        // HeartbeatFrequency::EveryDuration
        let every = Frequency::EveryDuration(Duration::from_millis(44));
        let rpc_every: RpcFrequency = every.clone().into();
        assert_eq!(every, rpc_every.try_into().unwrap());

        // HeartbeatFrequency::RandomMillis
        let random = Frequency::RandomMillis { start: 1, end: 44 };
        let rpc_random: RpcFrequency = random.clone().into();
        assert_eq!(random, rpc_random.try_into().unwrap());

        // Ensure Conversion to Duration Works
        let duration: Duration = random.clone().into();
        if let Frequency::RandomMillis { start, end } = random {
            assert!(start as u128 <= duration.as_millis());
            assert!(duration.as_millis() < end as u128);
        } else {
            panic!("expected Frequency::RandomMillis");
        }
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

    #[test]
    fn anti_entropy_fail_action() {
        let ignore = AntiEntropyFailAction::Ignore;
        let rpc_ignore: RpcAntiEntropyFailAction = ignore.clone().into();
        assert_eq!(ignore, rpc_ignore.into());
    }

    #[test]
    fn heartbeat() {
        let hb = ClusterHeartbeat::default();
        let rpc_hb = RpcClusterHeartbeat::from(hb.clone());

        assert_eq!(
            hb.frequency,
            Frequency::try_from(rpc_hb.frequency.unwrap()).unwrap()
        );
        assert_eq!(
            hb.fail_action,
            HeartbeatFailAction::from(
                RpcHeartbeatFailAction::try_from(rpc_hb.fail_action).unwrap()
            )
        );
        assert_eq!(hb.startup_grace_pings as u32, rpc_hb.startup_grace_pings);
        assert_eq!(
            hb.max_pings_before_evict as u32,
            rpc_hb.max_pings_before_evict
        );

        // Round-Trip
        assert_eq!(hb, ClusterHeartbeat::try_from(rpc_hb).unwrap());
    }

    #[test]
    fn anti_entropy() {
        let ae = ClusterAntiEntropy::default();
        let rpc_ae = RpcClusterAntiEntropy::from(ae.clone());

        assert_eq!(
            ae.frequency,
            Frequency::try_from(rpc_ae.frequency.unwrap()).unwrap()
        );
        assert_eq!(
            ae.fail_action,
            AntiEntropyFailAction::from(
                RpcAntiEntropyFailAction::try_from(rpc_ae.fail_action).unwrap()
            )
        );

        // Round-Trip
        assert_eq!(ae, ClusterAntiEntropy::try_from(rpc_ae).unwrap());
    }

    #[test]
    fn cluster_options() {
        let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
        let rpc_options = RpcClusterOptions::from(options.clone());

        assert_eq!(options.sharding_factor as u32, rpc_options.sharding_factor);
        assert_eq!(
            options.vnodes_per_shard as u32,
            rpc_options.vnodes_per_shard
        );
        assert_eq!(
            options.quorum,
            ClusterQuorum::from(rpc_options.quorum.unwrap())
        );
        assert_eq!(
            options.heartbeat,
            ClusterHeartbeat::try_from(rpc_options.heartbeat.unwrap()).unwrap()
        );
        assert_eq!(
            options.anti_entropy,
            ClusterAntiEntropy::try_from(rpc_options.anti_entropy.unwrap()).unwrap()
        );
        assert!(rpc_options.node_options.is_empty());
    }
    // TODO: Coverage - unit tests for TryFrom at impl TryFrom<RpcClusterHeartbeat> for ClusterHeartbeat {
    #[test]
    fn heartbeat_try_from() {
        let rpc_heartbeat: RpcClusterHeartbeat = ClusterHeartbeat::default().into();
        let heartbeat: Result<ClusterHeartbeat, RpcDecodeError> = rpc_heartbeat.try_into();

        assert!(heartbeat.is_ok());
        assert_eq!(rpc_heartbeat, heartbeat.unwrap().into());

        // Error case - HeartbeatFrequency Enum with unexpected value 44
        let mut rpc_heartbeat: RpcClusterHeartbeat = ClusterHeartbeat::default().into();
        rpc_heartbeat.fail_action = 44; // 0, 1, 2 are the only allowed values

        let err_heartbeat: Result<ClusterHeartbeat, RpcDecodeError> = rpc_heartbeat.try_into();
        assert!(matches!(
            err_heartbeat,
            Err(RpcDecodeError::UnexpectedEnumValue(_, 44))
        ));
    }

    #[test]
    fn anti_entropy_try_from() {
        let rpc_ae: RpcClusterAntiEntropy = ClusterAntiEntropy::default().into();
        let ae: Result<ClusterAntiEntropy, RpcDecodeError> = rpc_ae.try_into();

        assert!(ae.is_ok());
        assert_eq!(rpc_ae, ae.unwrap().into());

        // Error case - FailAction Enum with unexpected value 44
        let mut rpc_ae: RpcClusterAntiEntropy = ClusterAntiEntropy::default().into();
        rpc_ae.fail_action = 44; // 0, 1, 2 are the only allowed values

        let err_ae: Result<ClusterAntiEntropy, RpcDecodeError> = rpc_ae.try_into();
        assert!(matches!(
            err_ae,
            Err(RpcDecodeError::UnexpectedEnumValue(_, 44))
        ));

        // Error case - Frequency Enum is None when Some is expected
        let mut rpc_ae: RpcClusterAntiEntropy = ClusterAntiEntropy::default().into();
        rpc_ae.frequency = None;

        let err_ae: Result<ClusterAntiEntropy, RpcDecodeError> = rpc_ae.try_into();
        assert!(matches!(err_ae, Err(RpcDecodeError::MissingField(_))));
    }

    #[test]
    fn options_try_from() {
        let w_options: ClusterOptions<BitcaskInstance> = ClusterOptions::default();
        let rpc_options: RpcClusterOptions = w_options.clone().into();
        let options: Result<ClusterOptions<BitcaskInstance>, RpcDecodeError> =
            rpc_options.clone().try_into();

        assert!(options.is_ok());
        assert_eq!(rpc_options, options.unwrap().into()); // Holds only due to an assumptions that
        // options are always default - options.rs:63

        // Make a heartbeat field None when Some is expected
        let mut rpc_options: RpcClusterOptions = w_options.clone().into();

        rpc_options.anti_entropy = None;

        let err_options: Result<ClusterOptions<BitcaskInstance>, RpcDecodeError> =
            rpc_options.clone().try_into();
        assert!(matches!(err_options, Err(RpcDecodeError::MissingField(_))));

        // Make a heartbeat field None when Some is expected
        let mut rpc_options: RpcClusterOptions = w_options.clone().into();

        rpc_options.heartbeat = None;

        let err_options: Result<ClusterOptions<BitcaskInstance>, RpcDecodeError> =
            rpc_options.clone().try_into();
        assert!(matches!(err_options, Err(RpcDecodeError::MissingField(_))));

        // Make a quorum field None when Some is expected
        let mut rpc_options: RpcClusterOptions = w_options.clone().into();

        rpc_options.quorum = None;

        let err_options: Result<ClusterOptions<BitcaskInstance>, RpcDecodeError> =
            rpc_options.clone().try_into();
        assert!(matches!(err_options, Err(RpcDecodeError::MissingField(_))));

        // Recreate same error as heartbeat_try_from() at options.rs:600
        let mut rpc_options: RpcClusterOptions = w_options.clone().into();

        let mut existing = rpc_options.heartbeat.unwrap();
        existing.fail_action = 44;
        rpc_options.heartbeat = Some(existing);

        let err_options: Result<ClusterOptions<BitcaskInstance>, RpcDecodeError> =
            rpc_options.clone().try_into();
        assert!(matches!(
            err_options,
            Err(RpcDecodeError::UnexpectedEnumValue(_, 44))
        ));
    }
}
