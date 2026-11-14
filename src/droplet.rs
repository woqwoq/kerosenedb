use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use bitcask::KeyValueDatabase;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint},
};

use crate::{
    cluster::SHARD_SUBDIR_FORMAT,
    droplet::requests::{
        GetInternalRequest, GetInternalResponse, GetRequest, GetResponse, PingInternalRequest,
        PingInternalResponse, PingRequest, PingResponse, PutInternalRequest, PutInternalResponse,
        PutRequest, PutResponse, RemoveRequest, RemoveResponse,
        droplet_internal_service_client::DropletInternalServiceClient,
    },
    envelope::ClusterDataEnvelope,
    error::{ClusterError, QuorumError},
    options::ClusterOptions,
    ring::HashRing,
};

pub mod requests {
    tonic::include_proto!("kerosenedb.droplet");
}

pub struct Droplet<DB: KeyValueDatabase, C = Channel> {
    id: usize,
    dir: PathBuf,
    options: ClusterOptions<DB>,

    db: Arc<DB>,
    ring: HashRing<SocketAddr>,
    peers: HashMap<SocketAddr, DropletInternalServiceClient<C>>,
    running_address: SocketAddr,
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

impl<DB: KeyValueDatabase> Droplet<DB> {
    pub fn new(
        id: usize,
        dir: &Path,
        options: ClusterOptions<DB>,
        running_address: &SocketAddr,
        startup_peers: &[SocketAddr],
    ) -> Result<Self, ClusterError<DB::Error>> {
        let mut dir = dir.to_path_buf();
        dir.push(format!("{SHARD_SUBDIR_FORMAT}{id}"));
        let db = Arc::new(
            DB::open(&dir, options.node_options.clone()).map_err(ClusterError::NodeFailure)?,
        );

        let mut ring = HashRing::default();
        let mut peers = HashMap::new();
        for peer in startup_peers {
            ring.add_node(*peer);
            let channel = Endpoint::from_shared(format!("http://{}", peer))
                .unwrap()
                .connect_lazy();
            peers.insert(*peer, DropletInternalServiceClient::new(channel));
        }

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

    fn get_shards_for_key(&self, k: &[u8]) -> Result<Vec<SocketAddr>, ClusterError<Status>> {
        self.ring
            .get_node_replicated(&k, self.options.cluster_quorum.n_replicas)
            .ok_or(ClusterError::EmptyCluster)
    }

    async fn put_envelope(
        &self,
        k: &[u8],
        v: ClusterDataEnvelope,
    ) -> Result<(), ClusterError<Status>> {
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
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
            let mut db = self
                .peers
                .get(&db_addr)
                .ok_or(ClusterError::RingNotSynchronized)?
                .clone();

            let put_request = Request::new(PutInternalRequest {
                key: k.to_vec(),
                value: v.encode(),
            });

            match db.put_internal(put_request).await {
                Ok(_) => acks += 1,
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if acks < self.options.cluster_quorum.w_quorum {
            return Err(ClusterError::QuorumError(
                QuorumError::WriteQuorumUnsatisfied(failures),
            ));
        }

        Ok(())
    }
}

#[tonic::async_trait]
impl<DB> requests::droplet_service_server::DropletService for Droplet<DB>
where
    DB: KeyValueDatabase + Send + Sync + 'static,
    DB::Options: Send + Sync + 'static,
{
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        todo!("distributed get is not yet implemented")
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let inner = request.into_inner();

        match self
            .put_envelope(&inner.key, ClusterDataEnvelope::new(&inner.value))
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
            .put_envelope(&inner.key, ClusterDataEnvelope::tombstone())
            .await
        {
            Ok(()) => Ok(Response::new(RemoveResponse::default())),
            Err(e) => Err(Status::internal(format!("{e}"))),
        }
    }

    async fn ping(&self, _request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        Ok(Response::new(PingResponse::default()))
    }
}

#[tonic::async_trait]
impl<DB> requests::droplet_internal_service_server::DropletInternalService for Droplet<DB>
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
}
