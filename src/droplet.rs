use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
};

use bitcask::KeyValueDatabase;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint, Uri},
};

use crate::{
    cluster::SHARD_SUBDIR_FORMAT,
    droplet::requests::{
        GetRequest, GetResponse, PingRequest, PingResponse, PutRequest, PutResponse, RemoveRequest,
        RemoveResponse, droplet_service_client::DropletServiceClient,
    },
    error::ClusterError,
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

    db: DB,
    ring: HashRing<SocketAddr>,
    peers: HashMap<SocketAddr, DropletServiceClient<C>>,
    running_address: SocketAddr,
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
        let db = DB::open(&dir, options.node_options.clone()).map_err(ClusterError::NodeFailure)?;

        let mut ring = HashRing::default();
        let mut peers = HashMap::new();
        for peer in startup_peers {
            ring.add_node(*peer);
            let channel = Endpoint::from_shared(format!("http://{}", peer))
                .unwrap()
                .connect_lazy();
            peers.insert(*peer, DropletServiceClient::new(channel));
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
}

#[tonic::async_trait]
impl<DB> requests::droplet_service_server::DropletService for Droplet<DB>
where
    DB: KeyValueDatabase + Send + Sync + 'static,
    DB::Options: Send + Sync + 'static,
{
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let data = self
            .db
            .get(&request.into_inner().key)
            .unwrap()
            .map(|v| v.into_vec());

        let response = GetResponse { value: data };

        Ok(Response::new(response))
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let inner = request.into_inner();
        self.db.put(&inner.key, &inner.value).unwrap();

        Ok(Response::new(PutResponse::default()))
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveResponse>, Status> {
        self.db.remove(&request.into_inner().key).unwrap();

        Ok(Response::new(RemoveResponse::default()))
    }

    async fn ping(&self, _request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        Ok(Response::new(PingResponse::default()))
    }
}
