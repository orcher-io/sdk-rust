//! `no_api_key` sends no key while `ORCHER_API_KEY` is set, so a program
//! that talks to a second engine never sends it the first one's key. The
//! client runs against a gRPC server that records the `authorization` header
//! it is sent. One test sets the variable, so this file holds one test.

use std::sync::{Arc, Mutex};

use engine_proto::orcher::v1::namespace_service_server::{
    NamespaceService, NamespaceServiceServer,
};
use engine_proto::orcher::v1::*;
use orcher_sdk::client::ClientConfig;
use orcher_sdk::{Client, WorkerBuilder};
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
struct Engine {
    keys: Arc<Mutex<Vec<Option<String>>>>,
}

#[tonic::async_trait]
impl NamespaceService for Engine {
    async fn create_namespace(
        &self,
        _: Request<CreateNamespaceRequest>,
    ) -> Result<Response<CreateNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn get_namespace(
        &self,
        request: Request<GetNamespaceRequest>,
    ) -> Result<Response<GetNamespaceResponse>, Status> {
        let key = request
            .metadata()
            .get("authorization")
            .map(|value| value.to_str().unwrap().to_string());
        self.keys.lock().unwrap().push(key);
        Err(Status::not_found("fake engine"))
    }

    async fn list_namespaces(
        &self,
        _: Request<ListNamespacesRequest>,
    ) -> Result<Response<ListNamespacesResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn update_namespace(
        &self,
        _: Request<UpdateNamespaceRequest>,
    ) -> Result<Response<UpdateNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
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

async fn serve(engine: Engine) -> String {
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
    format!("http://{addr}")
}

/// The header the engine received for one call made with `config`.
async fn key_sent(engine: &Engine, config: ClientConfig) -> Option<String> {
    let client = Client::with_config(config).await.unwrap();
    let _ = client.get_namespace("orders").await;
    engine.keys.lock().unwrap().pop().expect("a call")
}

#[tokio::test]
async fn no_api_key_sends_none_while_the_variable_is_set() {
    std::env::set_var("ORCHER_API_KEY", "first-engine-key");
    let engine = Engine::default();
    let url = serve(engine.clone()).await;
    let config = || {
        let mut config = ClientConfig::default();
        config.server_url = url.clone();
        config
    };

    // The variable is sent when the code gives no key...
    assert_eq!(
        key_sent(&engine, config()).await.as_deref(),
        Some("Bearer first-engine-key")
    );
    // ...and nothing with no_api_key, as a field or as a call.
    let mut field = config();
    field.no_api_key = true;
    assert_eq!(key_sent(&engine, field).await, None);
    assert_eq!(key_sent(&engine, config().no_api_key()).await, None);

    // no_api_key() drops a key set before it; a key set in the field
    // together with no_api_key is refused.
    let after = config().with_api_key("key").no_api_key();
    assert_eq!(key_sent(&engine, after).await, None);
    let mut both = config().with_api_key("key");
    both.no_api_key = true;
    let Err(err) = Client::with_config(both).await else {
        panic!("a key with no_api_key must be refused");
    };
    assert!(err.to_string().contains("not both"), "{err}");

    // On the worker builder the last call wins; an empty key after
    // no_api_key does not bring the variable back.
    let worker = |builder: WorkerBuilder| async move {
        builder
            .task_queue("q")
            .build()
            .await
            .unwrap()
            .config()
            .api_key
            .clone()
    };
    let builder = || WorkerBuilder::new().server_url(url.clone());
    assert_eq!(worker(builder()).await.as_deref(), Some("first-engine-key"));
    assert_eq!(worker(builder().no_api_key()).await, None);
    assert_eq!(worker(builder().no_api_key().api_key("")).await, None);
    assert_eq!(
        worker(builder().no_api_key().api_key("second"))
            .await
            .as_deref(),
        Some("second")
    );
    assert_eq!(worker(builder().api_key("second").no_api_key()).await, None);
    std::env::remove_var("ORCHER_API_KEY");
}
