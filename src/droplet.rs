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

    async fn put_coordinated(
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

    async fn get_coordinated(&self, k: &[u8]) -> Result<Option<Box<[u8]>>, ClusterError<Status>> {
        // TODO: Return None instead of Error?
        if self.ring.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        // Ask HashRing what nodes house the given key: First node as per the hashed key and
        // n clockwise-next replicas according to quorum
        let db_addrs = self.get_shards_for_key(k)?;

        // TODO: add proper handling for a node that failed
        let mut failures: Vec<Status> = Vec::new();

        type ShardRetrievedData = (SocketAddr, Option<Box<[u8]>>);
        let mut retrieved: Vec<ShardRetrievedData> = Vec::new();

        // Perform the operation for every node and count acks
        for db_addr in db_addrs {
            // When the current node (coordinator) is one of the replicas we do a local write
            if db_addr == self.running_address {
                match self.db.get(k) {
                    Ok(value) => retrieved.push((db_addr, value)),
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

            let req = Request::new(GetInternalRequest { key: k.to_vec() });

            match db.get_internal(req).await {
                Ok(v) => {
                    retrieved.push((db_addr, v.into_inner().value.map(|v| v.into_boxed_slice())))
                }
                Err(e) => failures.push(e),
            };
        }

        // Tolerate failures as long as quorum is satisfied
        if retrieved.len() < self.options.cluster_quorum.r_quorum {
            return Err(ClusterError::QuorumError(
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
                    Err(e) => panic!("{e}"), // TODO: Handle this error
                },
                None => dbs_to_patch.push(db_id), // When entry is not found, we assume the shard is inconsistent. When at least one Some is found, we verify and perform read-repair
            }
        }

        // Get the entry with the freshest timestamp
        // Somes will contain either a real value or the fact the the entry has been deleted (tombstone), so
        // looking at the timestamp alone is sufficient to find the freshest entry
        if let Some((_, newest)) = somes.iter().max_by_key(|(_, data)| data.header.timestamp) {
            // TODO: Perform a patch write to nodes that are inconsistent with the freshest data
            let outdated: Vec<SocketAddr> = somes
                .iter()
                .filter(|(_, envelope)| newest.header.timestamp > envelope.header.timestamp)
                .map(|(db_addr, _)| *db_addr)
                .collect();
            dbs_to_patch.extend_from_slice(&outdated); // Shards that returned None and shards that
            // have outdated data

            // Best effor read-repair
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

    async fn patch_inconsistent_shards(
        &self,
        dbs_to_patch: &[SocketAddr],
        k: &[u8],
        newest: &ClusterDataEnvelope,
    ) -> Result<(), ClusterError<Status>> {
        for db_to_patch in dbs_to_patch {
            let Some(mut db) = self.peers.get(db_to_patch).cloned() else {
                continue;
            };

            let req = Request::new(PutInternalRequest {
                key: k.to_vec(),
                value: newest.encode(),
            });

            let _ = db
                .put_internal(req)
                .await
                .map_err(ClusterError::ReadPatchError);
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
