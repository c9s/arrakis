//! The gRPC face of the hub.

use std::collections::BTreeSet;
use std::sync::Arc;

use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::hub::{HubError, HubHandle, Published};
use crate::proto::v1 as pb;
use crate::subscriber::{Send, Subscriber};

pub(crate) struct Grpc {
    pub hub: HubHandle,
    /// Updates queued per subscriber before it counts as slow.
    pub subscriber_buffer: usize,
}

fn status(error: HubError) -> Status {
    match error {
        HubError::UnknownTopic(_) => Status::not_found(error.to_string()),
        HubError::Stopped => Status::unavailable(error.to_string()),
    }
}

fn message(p: &Published, send: Send) -> Option<pb::Update> {
    match send {
        Send::Skip => None,
        Send::Snapshot => Some(p.to_proto(true)),
        Send::Update | Send::Removed => Some(p.to_proto(false)),
    }
}

type Tx = mpsc::Sender<Result<pb::Update, Status>>;

/// Sends snapshots; false once the client is gone.
async fn snapshots(tx: &Tx, sub: &mut Subscriber, snapshots: &[Arc<Published>]) -> bool {
    for p in snapshots {
        if let Some(m) = message(p, sub.snapshot(p))
            && tx.send(Ok(m)).await.is_err()
        {
            return false;
        }
    }
    true
}

#[tonic::async_trait]
impl pb::feature_server::Feature for Grpc {
    type SubscribeStream = ReceiverStream<Result<pb::Update, Status>>;

    async fn list_topics(
        &self,
        _request: Request<pb::ListTopicsRequest>,
    ) -> Result<Response<pb::ListTopicsResponse>, Status> {
        let topics = self.hub.topics().await.map_err(status)?;
        Ok(Response::new(pb::ListTopicsResponse {
            topics: topics.iter().map(|t| t.to_proto()).collect(),
        }))
    }

    async fn subscribe(
        &self,
        request: Request<pb::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let topics: Vec<String> = request
            .into_inner()
            .topics
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut sub = Subscriber::default();
        let mut rx = self.hub.receiver().await.map_err(status)?;
        let first = if topics.is_empty() {
            sub.hold_all();
            self.hub.resync(Vec::new(), true).await.map_err(status)?
        } else {
            self.hub.snapshots(topics).await.map_err(status)?
        };
        let (tx, out) = mpsc::channel(self.subscriber_buffer.max(1));
        let hub = self.hub.clone();
        tokio::spawn(async move {
            if !snapshots(&tx, &mut sub, &first).await {
                return;
            }
            loop {
                match rx.recv().await {
                    Ok(p) => {
                        if let Some(m) = message(&p, sub.wants(&p))
                            && tx.send(Ok(m)).await.is_err()
                        {
                            return;
                        }
                    }
                    // Too slow: start every topic again from its latest value.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let Ok(again) = hub.resync(sub.topics(), sub.all()).await else {
                            return;
                        };
                        if !snapshots(&tx, &mut sub, &again).await {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(out)))
    }
}
