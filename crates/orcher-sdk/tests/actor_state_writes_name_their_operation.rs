//! An actor operation's state writes name the operation making them.
//!
//! The engine owning an actor instance accepts a write naming an operation
//! only from the operation it is running there. So when the instance moves to
//! another engine while an operation runs, that operation's writes are refused
//! by the new owner instead of racing the operation it admitted next. The
//! worker runs here against a real gRPC server that hands it one operation and
//! records the operation each state write names.

#![cfg(feature = "auto-register")]
#![allow(clippy::needless_update)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use orcher_proto::orcher::v1::actor_service_server::{ActorService, ActorServiceServer};
use orcher_proto::orcher::v1::worker_service_server::{WorkerService, WorkerServiceServer};
use orcher_proto::orcher::v1::*;
use orcher_sdk::prelude::{actor, operations, ActorContext};
use orcher_sdk::worker::WorkerBuilder;
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

const ACTOR: &str = "operation_ledger";
const OPERATION_ID: &str = "engine-a.4b8a1f0e-7d1c-4c55-9b53-1f6b0b1f2c3d";

#[derive(serde::Serialize, serde::Deserialize)]
pub struct PostInput {
    pub amount: i64,
}

/// Writes the instance's balance, then deletes it.
#[actor(name = "operation_ledger")]
pub struct OperationLedger;

#[operations]
impl OperationLedger {
    #[operation(exclusive)]
    pub async fn post(ctx: ActorContext, input: PostInput) -> orcher_sdk::Result<bool> {
        ctx.state().set("balance", &input.amount).await?;
        ctx.state().delete("balance").await?;
        Ok(true)
    }
}

#[derive(Default)]
struct Recorded {
    /// The RPC and the operation each state write named.
    writes: Vec<(&'static str, String)>,
    completions: Vec<CompleteActorOperationRequest>,
    handed: bool,
}

/// Hands out one operation and records the state writes and the completion.
#[derive(Clone, Default)]
struct FakeActorService {
    recorded: Arc<Mutex<Recorded>>,
}

#[tonic::async_trait]
impl ActorService for FakeActorService {
    async fn poll_actor_operation(
        &self,
        request: Request<PollActorOperationRequest>,
    ) -> Result<Response<PollActorOperationResponse>, Status> {
        let first = !std::mem::replace(&mut self.recorded.lock().unwrap().handed, true);
        if !first {
            let wait = request.into_inner().timeout_ms.clamp(10, 200);
            tokio::time::sleep(Duration::from_millis(wait)).await;
            return Ok(Response::new(PollActorOperationResponse::default()));
        }
        Ok(Response::new(PollActorOperationResponse {
            operations: vec![ActorOperation {
                operation_id: OPERATION_ID.to_string(),
                actor_name: ACTOR.to_string(),
                key: "account-1".to_string(),
                operation: "post".to_string(),
                payload: br#"{"amount":10}"#.to_vec(),
                mode: OperationMode::Exclusive as i32,
                execution_id: "exec-1".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }))
    }

    async fn complete_actor_operation(
        &self,
        request: Request<CompleteActorOperationRequest>,
    ) -> Result<Response<CompleteActorOperationResponse>, Status> {
        self.recorded
            .lock()
            .unwrap()
            .completions
            .push(request.into_inner());
        Ok(Response::new(CompleteActorOperationResponse {
            success: true,
            ..Default::default()
        }))
    }

    async fn get_state(
        &self,
        _: Request<GetStateRequest>,
    ) -> Result<Response<GetStateResponse>, Status> {
        Ok(Response::new(GetStateResponse::default()))
    }

    async fn set_state(
        &self,
        request: Request<SetStateRequest>,
    ) -> Result<Response<SetStateResponse>, Status> {
        let operation_id = request.into_inner().operation_id;
        self.recorded
            .lock()
            .unwrap()
            .writes
            .push(("SetState", operation_id));
        Ok(Response::new(SetStateResponse {
            success: true,
            version: "1".to_string(),
            ..Default::default()
        }))
    }

    async fn delete_state(
        &self,
        request: Request<DeleteStateRequest>,
    ) -> Result<Response<DeleteStateResponse>, Status> {
        let operation_id = request.into_inner().operation_id;
        self.recorded
            .lock()
            .unwrap()
            .writes
            .push(("DeleteState", operation_id));
        Ok(Response::new(DeleteStateResponse {
            success: true,
            existed: true,
            ..Default::default()
        }))
    }

    async fn list_state_keys(
        &self,
        _: Request<ListStateKeysRequest>,
    ) -> Result<Response<ListStateKeysResponse>, Status> {
        Ok(Response::new(ListStateKeysResponse::default()))
    }

    async fn invoke_operation(
        &self,
        _: Request<InvokeOperationRequest>,
    ) -> Result<Response<InvokeOperationResponse>, Status> {
        Err(Status::unimplemented("not served here"))
    }

    async fn register_handlers(
        &self,
        _: Request<RegisterHandlersRequest>,
    ) -> Result<Response<RegisterHandlersResponse>, Status> {
        Ok(Response::new(RegisterHandlersResponse {
            success: true,
            registration_id: "actor-registration".to_string(),
            ..Default::default()
        }))
    }

    async fn heartbeat(
        &self,
        _: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        Ok(Response::new(HeartbeatResponse {
            success: true,
            ..Default::default()
        }))
    }
}

/// Accepts the worker's registration and heartbeats.
#[derive(Clone, Default)]
struct FakeWorkerService;

#[tonic::async_trait]
impl WorkerService for FakeWorkerService {
    async fn register_worker(
        &self,
        _: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        Ok(Response::new(RegisterWorkerResponse {
            success: true,
            registration_id: "worker-registration".to_string(),
            ..Default::default()
        }))
    }

    async fn worker_heartbeat(
        &self,
        _: Request<WorkerHeartbeatRequest>,
    ) -> Result<Response<WorkerHeartbeatResponse>, Status> {
        Ok(Response::new(WorkerHeartbeatResponse {
            success: true,
            ..Default::default()
        }))
    }

    async fn deregister_worker(
        &self,
        _: Request<DeregisterWorkerRequest>,
    ) -> Result<Response<DeregisterWorkerResponse>, Status> {
        Ok(Response::new(DeregisterWorkerResponse {
            success: true,
            ..Default::default()
        }))
    }
}

#[tokio::test]
async fn an_operations_state_writes_name_the_operation() {
    let actors = FakeActorService::default();
    let recorded = actors.recorded.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(WorkerServiceServer::new(FakeWorkerService))
            .add_service(ActorServiceServer::new(actors))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    let worker = Arc::new(
        WorkerBuilder::new()
            .server_url(format!("http://{addr}"))
            .task_queue("operation-ledger-test")
            .heartbeat_interval(Duration::from_secs(3600))
            .build()
            .await
            .unwrap(),
    );
    let running = tokio::spawn({
        let worker = worker.clone();
        async move { worker.run().await }
    });

    tokio::time::timeout(Duration::from_secs(10), async {
        while recorded.lock().unwrap().completions.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker never completed the operation");
    worker.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(30), running).await;

    let recorded = recorded.lock().unwrap();
    assert_eq!(
        recorded.completions[0].status,
        ExecutionStatus::Success as i32,
        "the operation failed: {}",
        recorded.completions[0].error_message
    );
    assert_eq!(
        recorded.writes,
        [
            ("SetState", OPERATION_ID.to_string()),
            ("DeleteState", OPERATION_ID.to_string()),
        ]
    );
}
