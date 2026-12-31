use std::{
    collections::HashMap,
    net::{AddrParseError, SocketAddr},
};

use bitcask::KeyValueDatabase;
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};

use crate::{
    droplet::{
        rpc_utils::AntiEntropyDigest,
        topology::{ClusterTopology, ClusterTopologyView},
        transport_types::{
            AntiEntropyDigestInternalRequest, AntiEntropyRangeScanInternalRequest,
            ContainsInternalRequest, ContainsRequest, GetInternalRequest, GetRequest,
            KeysInternalRequest, KeysRequest, LengthRequest, OptionsRequest, PeersInternalRequest,
            PingInternalRequest, PingRequest, PutInternalRequest, PutRequest, RemoveRequest,
            TopologyRequest, TopologyResponse,
            anti_entropy_range_scan_internal_request::RpcScanRange,
            anti_entropy_range_scan_internal_response::KeyValueEntry,
            droplet_internal_service_client::DropletInternalServiceClient,
            droplet_service_client::DropletServiceClient, keys_internal_response::KeyEntry,
        },
    },
    error::{NetworkError, RpcDecodeError},
    options::ClusterOptions,
};

pub fn socket_addr_to_url(addr: &SocketAddr) -> String {
    format!("http://{}", addr)
}

#[derive(Clone)]
pub struct DropletInternalServiceClientWrapper<C = Channel> {
    inner: DropletInternalServiceClient<C>,
}

impl DropletInternalServiceClientWrapper {
    pub fn connect_lazy(target_addr: &SocketAddr) -> Result<Self, NetworkError> {
        Ok(Self {
            inner: DropletInternalServiceClient::new(
                Endpoint::from_shared(socket_addr_to_url(target_addr))
                    .map_err(NetworkError::EndpointConversion)?
                    .connect_lazy(),
            ),
        })
    }

    fn build_get_internal_request(key: &[u8]) -> Request<GetInternalRequest> {
        Request::new(GetInternalRequest { key: key.to_vec() })
    }

    fn build_put_internal_request(key: &[u8], value: &[u8]) -> Request<PutInternalRequest> {
        Request::new(PutInternalRequest {
            key: key.to_vec(),
            value: value.to_vec(),
        })
    }

    fn build_ping_internal_request() -> Request<PingInternalRequest> {
        Request::new(PingInternalRequest::default())
    }

    fn build_peers_internal_request() -> Request<PeersInternalRequest> {
        Request::new(PeersInternalRequest::default())
    }

    fn build_contains_internal_request(key: &[u8]) -> Request<ContainsInternalRequest> {
        Request::new(ContainsInternalRequest { key: key.to_vec() })
    }

    fn build_keys_internal_request() -> Request<KeysInternalRequest> {
        Request::new(KeysInternalRequest::default())
    }

    fn build_anti_entropy_digest_internal_request(
        source_addr: &SocketAddr,
    ) -> Request<AntiEntropyDigestInternalRequest> {
        Request::new(AntiEntropyDigestInternalRequest {
            source_addr: source_addr.to_string(),
        })
    }

    fn build_anti_entropy_range_scan_internal_request(
        source_addr: &SocketAddr,
        scan_range: &[RpcScanRange],
    ) -> Request<AntiEntropyRangeScanInternalRequest> {
        Request::new(AntiEntropyRangeScanInternalRequest {
            source_addr: source_addr.to_string(),
            scan_range: scan_range.to_vec(),
        })
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Box<[u8]>>, Status> {
        self.inner
            .clone()
            .get_internal(Self::build_get_internal_request(key))
            .await
            .map(|response| response.into_inner().value.map(|v| v.into_boxed_slice()))
    }

    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Status> {
        self.inner
            .clone()
            .put_internal(Self::build_put_internal_request(key, value))
            .await
            .map(|_| ())
    }

    pub async fn ping(&self) -> Result<(), Status> {
        self.inner
            .clone()
            .ping_internal(Self::build_ping_internal_request())
            .await
            .map(|_| ())
    }

    pub async fn peers(&self) -> Result<Vec<SocketAddr>, Status> {
        self.inner
            .clone()
            .peers_internal(Self::build_peers_internal_request())
            .await
            .map(|response| {
                response
                    .into_inner()
                    .peers
                    .iter()
                    .map(|addr_str| {
                        addr_str
                            .parse()
                            .map_err(|e| Status::internal(format!("{e}")))
                    })
                    .collect()
            })
            .and_then(|e| e)
    }

    pub async fn contains(&self, key: &[u8]) -> Result<bool, Status> {
        self.inner
            .clone()
            .contains_internal(Self::build_contains_internal_request(key))
            .await
            .map(|response| response.into_inner().contains)
    }

    pub async fn keys(&self) -> Result<Vec<KeyEntry>, Status> {
        self.inner
            .clone()
            .keys_internal(Self::build_keys_internal_request())
            .await
            .map(|response| response.into_inner().keys)
    }

    pub async fn anti_entropy_digest(
        &self,
        source_addr: &SocketAddr,
    ) -> Result<AntiEntropyDigest, Status> {
        self.inner
            .clone()
            .anti_entropy_digest_internal(Self::build_anti_entropy_digest_internal_request(
                source_addr,
            ))
            .await
            .and_then(|response| {
                AntiEntropyDigest::try_from(response.into_inner())
                    .map_err(|e| Status::internal(format!("{e}")))
            })
    }

    pub async fn anti_entropy_range_scan(
        &self,
        source_addr: &SocketAddr,
        scan_range: &[RpcScanRange],
    ) -> Result<Vec<KeyValueEntry>, Status> {
        self.inner
            .clone()
            .anti_entropy_range_scan_internal(Self::build_anti_entropy_range_scan_internal_request(
                source_addr,
                scan_range,
            ))
            .await
            .map(|response| response.into_inner().kv_pairs)
    }
}

// TODO: Unit tests
pub struct DropletServiceClientWrapper<C = Channel> {
    inner: DropletServiceClient<C>,
}

impl DropletServiceClientWrapper {
    pub fn connect_lazy(target_addr: &SocketAddr) -> Result<Self, NetworkError> {
        Ok(Self {
            inner: DropletServiceClient::new(
                Endpoint::from_shared(socket_addr_to_url(target_addr))
                    .map_err(NetworkError::EndpointConversion)?
                    .connect_lazy(),
            ),
        })
    }

    fn build_get_request(key: &[u8]) -> Request<GetRequest> {
        Request::new(GetRequest { key: key.to_vec() })
    }

    fn build_put_request(key: &[u8], value: &[u8]) -> Request<PutRequest> {
        Request::new(PutRequest {
            key: key.to_vec(),
            value: value.to_vec(),
        })
    }

    fn build_remove_request(key: &[u8]) -> Request<RemoveRequest> {
        Request::new(RemoveRequest { key: key.to_vec() })
    }

    fn build_ping_request() -> Request<PingRequest> {
        Request::new(PingRequest::default())
    }

    fn build_topology_request() -> Request<TopologyRequest> {
        Request::new(TopologyRequest::default())
    }

    fn build_contains_request(key: &[u8]) -> Request<ContainsRequest> {
        Request::new(ContainsRequest { key: key.to_vec() })
    }

    fn build_keys_request() -> Request<KeysRequest> {
        Request::new(KeysRequest::default())
    }

    fn build_length_request() -> Request<LengthRequest> {
        Request::new(LengthRequest::default())
    }

    fn build_options_request() -> Request<OptionsRequest> {
        Request::new(OptionsRequest::default())
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Box<[u8]>>, Status> {
        self.inner
            .clone()
            .get(Self::build_get_request(key))
            .await
            .map(|response| response.into_inner().value.map(|v| v.into_boxed_slice()))
    }

    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Status> {
        self.inner
            .clone()
            .put(Self::build_put_request(key, value))
            .await
            .map(|_| ())
    }

    pub async fn remove(&self, key: &[u8]) -> Result<(), Status> {
        self.inner
            .clone()
            .remove(Self::build_remove_request(key))
            .await
            .map(|_| ())
    }

    pub async fn ping(&self) -> Result<(), Status> {
        self.inner
            .clone()
            .ping(Self::build_ping_request())
            .await
            .map(|_| ())
    }

    fn process_topology(response: TopologyResponse) -> ClusterTopology {
        let mut topology: ClusterTopology = HashMap::new();

        // Handle failures
        for (failed_droplet_addr, err) in response.failures {
            if let Ok(failed_droplet_addr) = failed_droplet_addr.parse() {
                topology.insert(failed_droplet_addr, Err(Status::internal(err)));
            }
        }

        for (droplet_addr, view) in response.topology {
            // TODO: Think through what happens when we receive gibberish - we can't just ignore that
            if let Ok(droplet_addr) = droplet_addr.parse::<SocketAddr>()
                && let Ok(view) = view
                    .peers
                    .iter()
                    .map(|addr| addr.parse::<SocketAddr>())
                    .collect::<Result<ClusterTopologyView, AddrParseError>>()
            {
                topology.insert(droplet_addr, Ok(view));
            }
        }

        topology
    }

    pub async fn topology(&self) -> Result<ClusterTopology, Status> {
        self.inner
            .clone()
            .topology(Self::build_topology_request())
            .await
            .map(|response| Self::process_topology(response.into_inner()))
    }

    pub async fn contains(&self, key: &[u8]) -> Result<bool, Status> {
        self.inner
            .clone()
            .contains(Self::build_contains_request(key))
            .await
            .map(|response| response.into_inner().contains)
    }

    pub async fn keys(&self) -> Result<Vec<Box<[u8]>>, Status> {
        self.inner
            .clone()
            .keys(Self::build_keys_request())
            .await
            .map(|response| {
                response
                    .into_inner()
                    .keys
                    .into_iter()
                    .map(|k| k.into_boxed_slice())
                    .collect()
            })
    }

    pub async fn length(&self) -> Result<usize, Status> {
        self.inner
            .clone()
            .length(Self::build_length_request())
            .await
            .map(|response| response.into_inner().length as usize)
    }

    pub async fn options<DB: KeyValueDatabase>(&self) -> Result<ClusterOptions<DB>, Status> {
        self.inner
            .clone()
            .options(Self::build_options_request())
            .await
            .map(|response| {
                response
                    .into_inner()
                    .options
                    .ok_or(RpcDecodeError::MissingField(String::from("options")))
            })?
            .and_then(ClusterOptions::try_from)
            .map_err(|e| Status::internal(e.to_string()))
    }
}

#[cfg(test)]
mod internal {
    use std::net::SocketAddr;

    use bitcask::BitcaskInstance;
    use tonic::Request;

    use crate::{
        cluster::DropletHandle,
        droplet::{
            client::{DropletInternalServiceClientWrapper, socket_addr_to_url},
            coordinator::Droplet,
            topology::{ClusterTopology, DropletTopology},
            transport_types::{
                ContainsInternalRequest, GetInternalRequest, KeysInternalRequest,
                PeersInternalRequest, PingInternalRequest, PutInternalRequest,
                anti_entropy_range_scan_internal_request::RpcScanRange,
            },
        },
        envelope::ClusterDataEnvelope,
        options::{
            ClusterAntiEntropy, ClusterHeartbeat, ClusterOptions, ClusterQuorum,
            DEFAULT_VNODES_PER_SHARD, Frequency,
        },
    };

    async fn allocate_free_addr() -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("[::1]:0".parse::<SocketAddr>().unwrap())
            .await
            .unwrap();
        listener.local_addr().unwrap()
    }

    async fn start_droplet_with_peers(addr: &SocketAddr, peers: &[SocketAddr]) -> DropletHandle {
        let dir = tempfile::tempdir().unwrap();

        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(1, dir.path(), ClusterOptions::default(), addr, peers).unwrap();

        droplet_server.run()
    }

    #[test]
    fn socket_addr_to_url_ok() {
        let addr = "[::1]:50051";
        let socket_addr: SocketAddr = addr.parse().unwrap();

        assert_eq!(socket_addr_to_url(&socket_addr), format!("http://{addr}"));
    }

    #[tokio::test]
    async fn connect_lazy() {
        assert!(
            DropletInternalServiceClientWrapper::connect_lazy(&"[::1]:50051".parse().unwrap())
                .is_ok()
        );
    }

    #[test]
    fn build_get_internal_request() {
        assert_eq!(
            DropletInternalServiceClientWrapper::build_get_internal_request(b"hello world")
                .into_inner(),
            Request::new(GetInternalRequest {
                key: b"hello world".to_vec()
            })
            .into_inner()
        );
    }

    #[test]
    fn build_put_internal_request() {
        assert_eq!(
            DropletInternalServiceClientWrapper::build_put_internal_request(
                b"hello world",
                b"bye world"
            )
            .into_inner(),
            Request::new(PutInternalRequest {
                key: b"hello world".to_vec(),
                value: b"bye world".to_vec()
            })
            .into_inner()
        );
    }

    #[test]
    fn build_ping_internal_request() {
        assert_eq!(
            DropletInternalServiceClientWrapper::build_ping_internal_request().into_inner(),
            Request::new(PingInternalRequest::default()).into_inner()
        );
    }

    #[test]
    fn build_contains_internal_request() {
        assert_eq!(
            DropletInternalServiceClientWrapper::build_contains_internal_request(b"hello world")
                .into_inner(),
            Request::new(ContainsInternalRequest {
                key: b"hello world".to_vec()
            })
            .into_inner()
        );
    }

    #[test]
    fn build_peers_internal_request() {
        assert_eq!(
            DropletInternalServiceClientWrapper::build_peers_internal_request().into_inner(),
            Request::new(PeersInternalRequest::default()).into_inner()
        );
    }

    #[test]
    fn build_keys_internal_request() {
        assert_eq!(
            DropletInternalServiceClientWrapper::build_keys_internal_request().into_inner(),
            Request::new(KeysInternalRequest::default()).into_inner()
        );
    }

    #[tokio::test]
    async fn ping() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        assert!(client.ping().await.is_ok());
    }

    #[tokio::test]
    async fn put() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        for i in 0..100u32 {
            assert!(client.put(&i.to_be_bytes(), &i.to_be_bytes()).await.is_ok());
        }
    }

    #[tokio::test]
    async fn get() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        assert!(client.get(&0u32.to_be_bytes()).await.unwrap().is_none());

        for i in 0..100u32 {
            assert!(client.put(&i.to_be_bytes(), &i.to_be_bytes()).await.is_ok());
        }

        for i in 0..100u32 {
            assert_eq!(
                client.get(&i.to_be_bytes()).await.unwrap().unwrap(),
                Box::from(i.to_be_bytes())
            );
        }
    }

    #[tokio::test]
    async fn contains() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        assert!(!client.contains(&0u32.to_be_bytes()).await.unwrap());

        for i in 0..100u32 {
            assert!(client.put(&i.to_be_bytes(), &i.to_be_bytes()).await.is_ok());
        }

        for i in 0..100u32 {
            assert!(client.contains(&i.to_be_bytes()).await.unwrap());
        }
    }

    #[tokio::test]
    async fn keys() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        for i in 0..100u32 {
            assert!(
                client
                    .put(
                        &i.to_be_bytes(),
                        &ClusterDataEnvelope::new(&i.to_be_bytes()).encode()
                    )
                    .await
                    .is_ok()
            );
        }

        let keys = client.keys().await.unwrap();
        for i in 0..100u32 {
            assert_eq!(keys.iter().filter(|k| *k.key == i.to_be_bytes()).count(), 1);
        }

        for i in 0..50u32 {
            assert!(
                client
                    .put(&i.to_be_bytes(), &ClusterDataEnvelope::tombstone().encode())
                    .await
                    .is_ok()
            );
        }
        let keys = client.keys().await.unwrap();
        for i in 0..50u32 {
            assert_eq!(
                keys.iter()
                    .filter(|k| *k.key == i.to_be_bytes() && k.header.unwrap().is_tombstone)
                    .count(),
                1
            );
        }

        // Invoke an error by writing a non-envelope data and reading keys()
        assert!(
            client
                .put(&1u32.to_be_bytes(), &1u32.to_be_bytes())
                .await
                .is_ok()
        );

        let Err(err) = client.keys().await else {
            panic!("error expected!")
        };

        assert!(format!("{err}").contains("unsufficient size of the data evenlope"));
    }

    #[tokio::test]
    async fn peers() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        assert_eq!(client.peers().await.unwrap(), vec![]);
    }

    #[tokio::test]
    async fn anti_entropy_digest() {
        let addr = allocate_free_addr().await;
        let _droplet = start_droplet_with_peers(&addr, &[]).await;
        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        assert!(
            client
                .put(
                    &1u32.to_be_bytes(),
                    &ClusterDataEnvelope::new(&1u32.to_be_bytes()).encode()
                )
                .await
                .is_ok()
        );

        // Send a digest request with Droplet's own address to get a list of ALL keys in the digest.
        let digest1 = client.anti_entropy_digest(&addr).await.unwrap();

        assert!(
            client
                .put(
                    &2u32.to_be_bytes(),
                    &ClusterDataEnvelope::new(&2u32.to_be_bytes()).encode()
                )
                .await
                .is_ok()
        );

        // Produce another digest after modifying internal database state
        let digest2 = client.anti_entropy_digest(&addr).await.unwrap();

        assert_ne!(digest1, digest2);
        assert_ne!(digest1.root_hash, digest2.root_hash);

        assert_ne!(digest1.page_ranges, digest2.page_ranges);
    }

    #[tokio::test]
    async fn anti_entropy_range_scan() {
        let dir = tempfile::tempdir().unwrap();
        let addr = allocate_free_addr().await;
        let options = ClusterOptions::default()
            .sharding_factor(2)
            .quorum(ClusterQuorum::default().n_replicas(2))
            .anti_entropy(ClusterAntiEntropy::default().frequency(Frequency::Never))
            .heartbeat(ClusterHeartbeat::default().frequency(Frequency::Never));

        let other_droplet: SocketAddr = "127.0.0.1:8080".parse().unwrap();

        let droplet_server: Droplet<BitcaskInstance> =
            Droplet::new(1, dir.path(), options.clone(), &addr, &[other_droplet]).unwrap();
        let _handle = droplet_server.run();

        let client = DropletInternalServiceClientWrapper::connect_lazy(&addr).unwrap();

        // Write entries [0..100]
        for i in 0..100u32 {
            assert!(
                client
                    .put(
                        &i.to_be_bytes(),
                        &ClusterDataEnvelope::new(&i.to_be_bytes()).encode(),
                    )
                    .await
                    .is_ok()
            )
        }

        // Generate range parameter for the RPC
        let ranges: Vec<RpcScanRange> = vec![
            RpcScanRange {
                key_start_bound: 0u32.to_be_bytes().to_vec(),
                key_end_bound: 39u32.to_be_bytes().to_vec(),
            },
            RpcScanRange {
                key_start_bound: 70u32.to_be_bytes().to_vec(),
                key_end_bound: 99u32.to_be_bytes().to_vec(),
            },
        ];

        // We call the RPC having the node itself as the source to include all keys it stores
        let kv_pairs = client
            .anti_entropy_range_scan(&addr, &ranges)
            .await
            .unwrap();

        // Ensure the proper amount of entries has been returned
        assert_eq!(kv_pairs.len(), 40 + 30);
        for entry in kv_pairs.iter() {
            assert_eq!(
                &*ClusterDataEnvelope::decode(&entry.value).unwrap().data,
                entry.key
            );
        }

        // Second Part: We ensure that the Droplet returns only values that are shsared between
        // itself and the source (Droplet that has requested the scan).

        // Create a topology to emulate what our node sees
        let topology =
            DropletTopology::new(options.quorum.n_replicas, options.vnodes_per_shard, &addr);

        // Add  fake node to the topology
        topology.add_peer(&other_droplet);

        // Find all keys that are common between our droplet and a fake node
        let mut expected_common: Vec<Box<[u8]>> = Vec::new();
        for i in 0..100u32 {
            if !(40..70).contains(&i) // Respect the range
                && topology
                    .get_shards_for_key(&i.to_be_bytes())
                    .unwrap()
                    .contains(&other_droplet)
            {
                expected_common.push(Box::from(i.to_be_bytes()));
            }
        }

        // We will be very lucky if both Droplets share the same exact set of keys
        assert!(kv_pairs.len() >= expected_common.len());

        // Call the RPC having the fake node as the source
        let mut common_kv_pairs = client
            .anti_entropy_range_scan(&other_droplet, &ranges)
            .await
            .unwrap();

        // Ensure the proper amount of entries has been returned
        assert_eq!(common_kv_pairs.len(), expected_common.len());
        for entry in kv_pairs.iter() {
            assert_eq!(
                &*ClusterDataEnvelope::decode(&entry.value).unwrap().data,
                entry.key
            );
        }

        expected_common.sort();
        common_kv_pairs.sort_by_key(|kv| kv.key.clone());

        expected_common
            .into_iter()
            .enumerate()
            .for_each(|(i, k)| assert_eq!(&*k, &common_kv_pairs.get(i).unwrap().key));

        // Third Part: Ensure that the boundaries are respected
        // Empty range
        assert_eq!(
            client
                .anti_entropy_range_scan(&addr, &[])
                .await
                .unwrap()
                .len(),
            0
        );

        // Range Bounds are inclusive
        assert_eq!(
            client
                .anti_entropy_range_scan(
                    &addr,
                    &[RpcScanRange {
                        key_start_bound: 0u32.to_be_bytes().to_vec(),
                        key_end_bound: 0u32.to_be_bytes().to_vec(),
                    },]
                )
                .await
                .unwrap()
                .len(),
            1
        );

        // Range Bounds are inclusive
        assert_eq!(
            client
                .anti_entropy_range_scan(
                    &addr,
                    &[RpcScanRange {
                        key_start_bound: 0u32.to_be_bytes().to_vec(),
                        key_end_bound: 1u32.to_be_bytes().to_vec(),
                    },]
                )
                .await
                .unwrap()
                .len(),
            2
        );

        // No Duplicates allwed
        assert_eq!(
            client
                .anti_entropy_range_scan(
                    &addr,
                    &[
                        RpcScanRange {
                            key_start_bound: 0u32.to_be_bytes().to_vec(),
                            key_end_bound: 100u32.to_be_bytes().to_vec(),
                        },
                        RpcScanRange {
                            key_start_bound: 0u32.to_be_bytes().to_vec(),
                            key_end_bound: 1u32.to_be_bytes().to_vec(),
                        },
                    ]
                )
                .await
                .unwrap()
                .len(),
            100
        );
    }
}
