use bitcask::KeyValueDatabase;
use tonic::{Request, Response, Status};

use crate::{
    droplet::{
        coordinator::Droplet,
        transport_types::{
            self, AntiEntropyDigestInternalRequest, AntiEntropyDigestInternalResponse,
            AntiEntropyRangeScanInternalRequest, AntiEntropyRangeScanInternalResponse,
            ContainsInternalRequest, ContainsInternalResponse, ContainsRequest, ContainsResponse,
            GetInternalRequest, GetInternalResponse, GetRequest, GetResponse, KeysInternalRequest,
            KeysInternalResponse, KeysRequest, KeysResponse, LengthRequest, LengthResponse,
            OptionsRequest, OptionsResponse, PeersInternalRequest, PeersInternalResponse,
            PingInternalRequest, PingInternalResponse, PingRequest, PingResponse,
            PutInternalRequest, PutInternalResponse, PutRequest, PutResponse, RemoveRequest,
            RemoveResponse, TopologyRequest, TopologyResponse, options_response::RpcClusterOptions,
        },
    },
    envelope::ClusterDataEnvelope,
};

// Customer-Facing Droplet Service API
#[tonic::async_trait]
impl<DB> transport_types::droplet_service_server::DropletService for Droplet<DB>
where
    DB: KeyValueDatabase + Send + Sync + 'static,
    DB::Options: Send + Sync + 'static,
{
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let inner = request.into_inner();

        match self.get_coordinated(&inner.key).await {
            Ok(value) => Ok(Response::new(GetResponse {
                value: value.map(|v| v.to_vec()),
            })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let inner = request.into_inner();

        match self
            .put_coordinated(&inner.key, ClusterDataEnvelope::new(&inner.value))
            .await
        {
            Ok(()) => Ok(Response::new(PutResponse::default())),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveResponse>, Status> {
        let inner = request.into_inner();

        match self
            .put_coordinated(&inner.key, ClusterDataEnvelope::tombstone())
            .await
        {
            Ok(()) => Ok(Response::new(RemoveResponse::default())),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn ping(&self, _request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        Ok(Response::new(PingResponse::default()))
    }

    async fn topology(
        &self,
        _: Request<TopologyRequest>,
    ) -> Result<Response<TopologyResponse>, Status> {
        match self.topology_coordinated().await {
            Ok((topology, failures)) => Ok(Response::new(TopologyResponse { topology, failures })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn contains(
        &self,
        request: Request<ContainsRequest>,
    ) -> Result<Response<ContainsResponse>, Status> {
        let inner = request.into_inner();

        match self.contains_coordinated(&inner.key).await {
            Ok(contains) => Ok(Response::new(ContainsResponse { contains })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn length(&self, _: Request<LengthRequest>) -> Result<Response<LengthResponse>, Status> {
        match self.keys_coordinated().await {
            Ok(keys) => Ok(Response::new(LengthResponse {
                length: keys.len() as u64,
            })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn keys(&self, _: Request<KeysRequest>) -> Result<Response<KeysResponse>, Status> {
        match self.keys_coordinated().await {
            Ok(keys) => Ok(Response::new(KeysResponse {
                keys: keys.into_iter().map(|k| k.into_vec()).collect(),
            })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn options(
        &self,
        _: Request<OptionsRequest>,
    ) -> Result<Response<OptionsResponse>, Status> {
        Ok(Response::new(OptionsResponse {
            options: Some(RpcClusterOptions::from(self.options.clone())),
        }))
    }
}

// Internal Droplet Service Implementation
#[tonic::async_trait]
impl<DB> transport_types::droplet_internal_service_server::DropletInternalService for Droplet<DB>
where
    DB: KeyValueDatabase + Send + Sync + 'static,
    DB::Options: Send + Sync + 'static,
{
    async fn get_internal(
        &self,
        request: Request<GetInternalRequest>,
    ) -> Result<Response<GetInternalResponse>, Status> {
        let inner = request.into_inner();

        match self.db.get(&inner.key) {
            Ok(value) => Ok(Response::new(GetInternalResponse {
                value: value.map(|v| v.into_vec()),
            })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn put_internal(
        &self,
        request: Request<PutInternalRequest>,
    ) -> Result<Response<PutInternalResponse>, Status> {
        let inner = request.into_inner();

        match self.db.put(&inner.key, &inner.value) {
            Ok(()) => Ok(Response::new(PutInternalResponse::default())),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn ping_internal(
        &self,
        _: Request<PingInternalRequest>,
    ) -> Result<Response<PingInternalResponse>, Status> {
        Ok(Response::new(PingInternalResponse::default()))
    }

    async fn peers_internal(
        &self,
        _: Request<PeersInternalRequest>,
    ) -> Result<Response<PeersInternalResponse>, Status> {
        Ok(Response::new(PeersInternalResponse {
            peers: self
                .topology
                .peer_addresses()
                .iter()
                .map(|k| k.to_string())
                .collect(),
        }))
    }

    async fn contains_internal(
        &self,
        request: Request<ContainsInternalRequest>,
    ) -> Result<Response<ContainsInternalResponse>, Status> {
        let inner = request.into_inner();

        Ok(Response::new(ContainsInternalResponse {
            contains: self.db.contains(&inner.key),
        }))
    }

    async fn keys_internal(
        &self,
        _: Request<KeysInternalRequest>,
    ) -> Result<Response<KeysInternalResponse>, Status> {
        Ok(Response::new(KeysInternalResponse {
            keys: self
                .keys_internal()
                .map_err(|e| Status::internal(format!("{e}")))?,
        }))
    }

    async fn anti_entropy_digest_internal(
        &self,
        request: Request<AntiEntropyDigestInternalRequest>,
    ) -> Result<Response<AntiEntropyDigestInternalResponse>, Status> {
        let inner = request.into_inner();

        match self.anti_entropy_digest_internal(inner.source_addr) {
            Ok(digest) => Ok(Response::new(AntiEntropyDigestInternalResponse::from(
                digest,
            ))),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn anti_entropy_range_scan_internal(
        &self,
        request: Request<AntiEntropyRangeScanInternalRequest>,
    ) -> Result<Response<AntiEntropyRangeScanInternalResponse>, Status> {
        let inner = request.into_inner();

        match self.anti_entropy_range_scan_internal(inner.source_addr, inner.scan_range) {
            Ok(kv_pairs) => Ok(Response::new(AntiEntropyRangeScanInternalResponse {
                kv_pairs,
            })),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }
}
