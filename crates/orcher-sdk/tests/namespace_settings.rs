//! A namespace's description, owner and retention period reach the engine
//! from `create_namespace_with` and `update_namespace_with`, with the period
//! in the field the engine applies. The client runs here against a real gRPC
//! server that serves only `NamespaceService` and records what it is sent.

#![allow(clippy::needless_update)]

use std::sync::{Arc, Mutex};

use engine_proto::orcher::v1::namespace_service_server::{
    NamespaceService, NamespaceServiceServer,
};
use engine_proto::orcher::v1::*;
use orcher_sdk::{Client, NamespaceSettings};
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
struct Engine {
    creates: Arc<Mutex<Vec<CreateNamespaceRequest>>>,
    updates: Arc<Mutex<Vec<UpdateNamespaceRequest>>>,
}

fn answer(name: String) -> Option<NamespaceInfo> {
    Some(NamespaceInfo {
        name,
        retention_days: Some(30),
        ..Default::default()
    })
}

#[tonic::async_trait]
impl NamespaceService for Engine {
    async fn create_namespace(
        &self,
        request: Request<CreateNamespaceRequest>,
    ) -> Result<Response<CreateNamespaceResponse>, Status> {
        let request = request.into_inner();
        let name = request.name.clone();
        self.creates.lock().unwrap().push(request);
        Ok(Response::new(CreateNamespaceResponse {
            namespace: answer(name),
            ..Default::default()
        }))
    }

    async fn get_namespace(
        &self,
        _: Request<GetNamespaceRequest>,
    ) -> Result<Response<GetNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn list_namespaces(
        &self,
        _: Request<ListNamespacesRequest>,
    ) -> Result<Response<ListNamespacesResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn update_namespace(
        &self,
        request: Request<UpdateNamespaceRequest>,
    ) -> Result<Response<UpdateNamespaceResponse>, Status> {
        let request = request.into_inner();
        let name = request.name.clone();
        self.updates.lock().unwrap().push(request);
        Ok(Response::new(UpdateNamespaceResponse {
            namespace: answer(name),
            ..Default::default()
        }))
    }

    async fn deprecate_namespace(
        &self,
        _: Request<DeprecateNamespaceRequest>,
    ) -> Result<Response<DeprecateNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn delete_namespace(
        &self,
        _: Request<DeleteNamespaceRequest>,
    ) -> Result<Response<DeleteNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }
}

async fn connect(engine: Engine) -> Client {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(NamespaceServiceServer::new(engine))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    Client::connect(format!("http://{addr}")).await.unwrap()
}

#[tokio::test]
async fn create_namespace_with_sends_its_settings() {
    let engine = Engine::default();
    let client = connect(engine.clone()).await;

    let created = client
        .create_namespace_with(
            "billing",
            NamespaceSettings::new()
                .with_description("Invoices and payment runs")
                .with_owner_email("billing@example.com")
                .with_retention_days(14),
        )
        .await
        .unwrap();
    assert_eq!(created.name, "billing");

    let creates = engine.creates.lock().unwrap();
    let sent = creates.last().expect("a creation");
    assert_eq!(sent.name, "billing");
    assert_eq!(sent.description, "Invoices and payment runs");
    assert_eq!(sent.owner_email, "billing@example.com");
    assert_eq!(sent.retention_days, Some(14));
}

#[tokio::test]
async fn create_namespace_sends_the_period_the_engine_applies() {
    let engine = Engine::default();
    let client = connect(engine.clone()).await;

    client.create_namespace("shop", 7).await.unwrap();

    assert_eq!(engine.creates.lock().unwrap()[0].retention_days, Some(7));
}

#[tokio::test]
async fn update_namespace_with_changes_only_what_it_sets() {
    let engine = Engine::default();
    let client = connect(engine.clone()).await;

    client
        .update_namespace_with("billing", NamespaceSettings::new().with_retention_days(90))
        .await
        .unwrap();

    let updates = engine.updates.lock().unwrap();
    let sent = updates.last().expect("an update");
    assert_eq!(sent.name, "billing");
    assert_eq!(sent.retention_days, Some(90));
    assert_eq!(sent.description, "");
    assert_eq!(sent.owner_email, "");
}
