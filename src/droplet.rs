use std::{collections::HashMap, sync::RwLock};

use tonic::{Request, Response, Status};

use crate::droplet::requests::{
    GetRequest, GetResponse, PingRequest, PingResponse, PutRequest, PutResponse, RemoveRequest,
    RemoveResponse,
};

pub mod requests {
    tonic::include_proto!("kerosenedb.droplet");
}

#[derive(Default)]
pub struct Droplet {
    db: RwLock<HashMap<Vec<u8>, Vec<u8>>>,
}

#[tonic::async_trait]
impl requests::droplet_service_server::DropletService for Droplet {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let data = self
            .db
            .read()
            .unwrap()
            .get(&request.into_inner().key)
            .cloned();

        let response = GetResponse { value: data };

        Ok(Response::new(response))
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let inner = request.into_inner();
        self.db.write().unwrap().insert(inner.key, inner.value);

        Ok(Response::new(PutResponse::default()))
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveResponse>, Status> {
        self.db.write().unwrap().remove(&request.into_inner().key);

        Ok(Response::new(RemoveResponse::default()))
    }

    async fn ping(&self, request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        Ok(Response::new(PingResponse::default()))
    }
}
