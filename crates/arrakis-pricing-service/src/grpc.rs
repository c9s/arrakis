//! The gRPC face of the hub.

use std::collections::BTreeSet;

use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::hub::{HubError, HubHandle};
use crate::proto::v1 as pb;
use crate::subscriber::Subscriber;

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

#[tonic::async_trait]
impl pb::pricing_server::Pricing for Grpc {
    type SubscribeStream = ReceiverStream<Result<pb::Update, Status>>;

    async fn list_topics(
        &self,
        _request: Request<pb::ListTopicsRequest>,
    ) -> Result<Response<pb::ListTopicsResponse>, Status> {
        let topics = self.hub.topics().await.map_err(status)?;
        Ok(Response::new(pb::ListTopicsResponse { topics }))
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
        if topics.is_empty() {
            return Err(Status::invalid_argument("no topics"));
        }
        let mut rx = self.hub.receiver().await.map_err(status)?;
        let snapshots = self.hub.snapshots(topics).await.map_err(status)?;
        let (tx, out) = mpsc::channel(self.subscriber_buffer.max(1));
        let hub = self.hub.clone();
        tokio::spawn(async move {
            let mut sub = Subscriber::default();
            for p in &snapshots {
                sub.snapshot(p);
                if tx.send(Ok(p.to_proto(true))).await.is_err() {
                    return;
                }
            }
            loop {
                match rx.recv().await {
                    Ok(p) => {
                        if sub.wants(&p) && tx.send(Ok(p.to_proto(false))).await.is_err() {
                            return;
                        }
                    }
                    // Too slow: start every topic again from its latest value.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let Ok(snapshots) = hub.snapshots(sub.topics()).await else {
                            return;
                        };
                        for p in &snapshots {
                            sub.snapshot(p);
                            if tx.send(Ok(p.to_proto(true))).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(out)))
    }
}
