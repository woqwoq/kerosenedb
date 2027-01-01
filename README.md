# KeroseneDB

A distributed, Dynamo-style key-value database in Rust built on gRPC (`tonic` / `prost`) and [bitcask](https://github.com/woqwoq/bitcask). Each node (`Droplet`) coordinates reads and writes over a consistent hash ring with configurable quorums, read repair, failure detection, and Merkle search tree anti-entropy.

## Features

- Consistent hashing (`HashRing`) with configurable virtual nodes (`vnodes_per_shard`)
- Coordinator-routed replication with configurable `N`, `W`, and `R` quorums (`R + W > N` validated at startup)
- Last-write-wins conflict resolution using `ClusterDataEnvelope` UNIX millisecond timestamps and tombstones for deletes
- Synchronous read repair (`patch_inconsistent_shards`) updating stale or missing replicas during `get` requests
- Background pull-based anti-entropy using `merkle-search-tree` digests and range scans
- Heartbeat failure detection with `Ignore`, `Failfast`, and `Suspect` modes (including startup grace pings and peer eviction)
- Decoupled storage backend via `bitcask::KeyValueDatabase`
- Local multi-node cluster harness (`LocalCluster`) for testing and development

## Usage

```rust
use std::{path::Path, time::Duration};

use bitcask::BitcaskInstance;
use kerosenedb::{
    cluster::LocalCluster,
    options::{
        ClusterAntiEntropy, ClusterHeartbeat, ClusterOptions, ClusterQuorum, Frequency,
        HeartbeatFailAction,
    },
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options: ClusterOptions<BitcaskInstance> = ClusterOptions::default()
        .sharding_factor(3)
        .quorum(
            ClusterQuorum::default()
                .n_replicas(3)
                .r_quorum(2)
                .w_quorum(2),
        )
        .heartbeat(
            ClusterHeartbeat::default()
                .frequency(Frequency::EveryDuration(Duration::from_millis(500)))
                .fail_action(HeartbeatFailAction::Suspect),
        )
        .anti_entropy(
            ClusterAntiEntropy::default()
                .frequency(Frequency::EveryDuration(Duration::from_secs(5))),
        );

    let cluster = LocalCluster::start(Path::new("./cluster"), options)?;

    cluster.put(b"hello", b"world").await?;
    assert_eq!(cluster.get(b"hello").await?.as_deref(), Some(b"world".as_slice()));
    assert!(cluster.contains(b"hello").await?);

    cluster.remove(b"hello").await?;
    assert_eq!(cluster.get(b"hello").await?, None);

    Ok(())
}
```

## RPC API

The gRPC definitions live in [src/proto/droplet.proto](src/proto/droplet.proto) and split into two services:

- `DropletService` (client-facing): `Get`, `Put`, `Remove`, `Contains`, `Keys`, `Length`, `Ping`, `Topology`, `Options`
- `DropletInternalService` (peer-to-peer internal service): `GetInternal`, `PutInternal`, `PingInternal`, `PeersInternal`, `ContainsInternal`, `KeysInternal`, `AntiEntropyDigestInternal`, `AntiEntropyRangeScanInternal`

## Configuration

`ClusterOptions<DB>` validates invariants on `ClusterOptions::validate()` and `Droplet::new()`:

- `sharding_factor`: number of nodes in the cluster (default `5`)
- `vnodes_per_shard`: virtual nodes per physical node on the hash ring (default `3`)
- `quorum`: `n_replicas` (default `3`), `w_quorum` (default `2`), and `r_quorum` (default `2`), requiring `r_quorum + w_quorum > n_replicas` to satisfy the read and write intersection invariant
- `heartbeat`: `frequency` (`Never` by default, `EveryDuration(Duration)`, or `RandomMillis { start, end }`), `fail_action` (`Ignore`, `Failfast`, or `Suspect`), `startup_grace_pings` (default `1`), and `max_pings_before_evict` (default `3`)
- `anti_entropy`: `frequency` (`Never` by default, `EveryDuration(Duration)`, or `RandomMillis { start, end }`) and `fail_action` (`Ignore`)
- `node_options`: storage engine configuration passed to `DB::open` (`BitcaskOptions::default()` by default)

## Development

Building requires `protoc` (Protobuf compiler) for `tonic-prost-build` in [build.rs](build.rs).

Run the test suite sequentially (local cluster integration tests bind loopback sockets and use heartbeat/anti-entropy timers):

```sh
RUST_TEST_THREADS=1 cargo test
```

Run the sample binary in [src/main.rs](src/main.rs):

```sh
cargo run
```
