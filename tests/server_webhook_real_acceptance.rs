//! Real local HTTP acceptance for the existing Webhook transport.
//!
//! This exercises an actual TCP listener and reqwest request. It deliberately
//! does not introduce retry, signing or queue policy before those contracts are
//! agreed for Server productionization.

use axum::{Router, extract::Json, http::StatusCode, routing::post};
use halo::agent::{
    Error,
    protocol::a2a::{StreamResponse, TaskState, TaskStatus, TaskStatusUpdateEvent},
    server::webhook::Webhook,
};
use serde_json::{Map, Value};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[tokio::test]
async fn real_local_http_webhook_delivers_projected_event() -> Result<(), Error> {
    let (sender, mut receiver) = mpsc::unbounded_channel::<Value>();
    let app = Router::new().route(
        "/hook",
        post(move |Json(value): Json<Value>| {
            let sender = sender.clone();
            async move {
                sender
                    .send(value)
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
                    .map(|_| StatusCode::NO_CONTENT)
            }
        }),
    );
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .map_err(|error| Error::new("TRANSPORT", error.to_string()))?;
    let address = listener
        .local_addr()
        .map_err(|error| Error::new("TRANSPORT", error.to_string()))?;
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .map_err(|error| Error::new("TRANSPORT", error.to_string()))
    });

    let response = StreamResponse::TaskStatusUpdateEvent(TaskStatusUpdateEvent {
        task_id: "task-webhook-1".into(),
        context_id: "session-webhook-1".into(),
        status: TaskStatus {
            state: TaskState::Completed,
            message: None,
        },
        metadata: Map::new(),
    });
    Webhook::new(format!("http://{address}/hook"))?
        .send(&response)
        .await?;

    let received = tokio::time::timeout(std::time::Duration::from_secs(2), receiver.recv())
        .await
        .map_err(|_| Error::new("TIMEOUT", "webhook receiver timed out"))?
        .ok_or_else(|| Error::new("TRANSPORT", "webhook receiver closed"))?;
    assert_eq!(received["statusUpdate"]["taskId"], "task-webhook-1");
    assert_eq!(
        received["statusUpdate"]["status"]["state"],
        "TASK_STATE_COMPLETED"
    );

    server.abort();
    Ok(())
}
