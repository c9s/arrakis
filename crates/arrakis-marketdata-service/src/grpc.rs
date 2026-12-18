//! The gRPC face of the hub.

use std::collections::BTreeSet;

use arrakis_marketdata::Topic;
use arrakis_marketdata_proto::v1 as pb;
use tokio::sync::mpsc;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::{BroadcastStream, ReceiverStream};
use tokio_stream::{StreamExt as _, StreamMap};
use tonic::{Request, Response, Status};

use crate::hub::{HubError, HubHandle, Subscribed};

pub(crate) struct Grpc {
    pub hub: HubHandle,
    /// Updates queued per subscriber before its forwarder waits on it.
    pub subscriber_buffer: usize,
}

fn status(error: HubError) -> Status {
    match error {
        HubError::UnknownTopic(_) => Status::not_found(error.to_string()),
        HubError::WrongKind(..) => Status::invalid_argument(error.to_string()),
        HubError::Stopped => Status::unavailable(error.to_string()),
    }
}

fn topic(wire: Option<&pb::Topic>) -> Result<Topic, Status> {
    let wire = wire.ok_or_else(|| Status::invalid_argument("missing topic"))?;
    Topic::try_from(wire).map_err(|e| Status::invalid_argument(format!("invalid topic: {e}")))
}

fn size(n: u32) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

#[tonic::async_trait]
impl pb::market_data_server::MarketData for Grpc {
    type SubscribeStream = ReceiverStream<Result<pb::Update, Status>>;

    async fn list_topics(
        &self,
        _request: Request<pb::ListTopicsRequest>,
    ) -> Result<Response<pb::ListTopicsResponse>, Status> {
        let topics = self.hub.topics().await.map_err(status)?;
        let topics = topics
            .iter()
            .map(|t| pb::TopicInfo {
                topic: pb::Topic::try_from(t).ok(),
                key: t.to_string(),
            })
            .collect();
        Ok(Response::new(pb::ListTopicsResponse { topics }))
    }

    async fn subscribe(
        &self,
        request: Request<pb::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let request = request.into_inner();
        if request.topics.is_empty() {
            return Err(Status::invalid_argument("no topics to subscribe to"));
        }
        // A topic listed twice is streamed once.
        let topics: BTreeSet<Topic> = request
            .topics
            .iter()
            .map(|t| topic(Some(t)))
            .collect::<Result<_, _>>()?;
        let kline_history = size(request.kline_history);
        let subscribed = self
            .hub
            .subscribe(topics.into_iter().collect(), kline_history)
            .await
            .map_err(status)?;
        let (tx, rx) = mpsc::channel(self.subscriber_buffer.max(1));
        tokio::spawn(forward(self.hub.clone(), subscribed, kline_history, tx));
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn get_k_lines(
        &self,
        request: Request<pb::GetKLinesRequest>,
    ) -> Result<Response<pb::KLineSnapshot>, Status> {
        let request = request.into_inner();
        let topic = topic(request.topic.as_ref())?;
        let snapshot = self
            .hub
            .klines(topic, size(request.limit))
            .await
            .map_err(status)?;
        Ok(Response::new(snapshot))
    }

    async fn get_order_book(
        &self,
        request: Request<pb::GetOrderBookRequest>,
    ) -> Result<Response<pb::OrderBook>, Status> {
        let request = request.into_inner();
        let topic = topic(request.topic.as_ref())?;
        let book = self
            .hub
            .book(topic, size(request.depth))
            .await
            .map_err(status)?;
        Ok(Response::new(book))
    }
}

/// Copies one subscriber's topics into its response stream.
///
/// The response stream is bounded: when the client reads slowly this task
/// waits, its broadcast receivers fill up, and once one has lost updates
/// the topic is resubscribed, sending a fresh snapshot in place of what was
/// missed. Ends when the client goes away or the hub stops.
async fn forward(
    hub: HubHandle,
    subscribed: Vec<Subscribed>,
    kline_history: usize,
    out: mpsc::Sender<Result<pb::Update, Status>>,
) {
    let mut topics = Vec::with_capacity(subscribed.len());
    let mut streams = StreamMap::new();
    for (i, s) in subscribed.into_iter().enumerate() {
        if out.send(Ok(s.snapshot)).await.is_err() {
            return;
        }
        streams.insert(i, BroadcastStream::new(s.updates));
        topics.push(s.topic);
    }
    loop {
        let next = tokio::select! {
            () = out.closed() => return,
            next = streams.next() => next,
        };
        // No streams left: the hub stopped.
        let Some((i, item)) = next else { return };
        let update = match item {
            Ok(update) => std::sync::Arc::unwrap_or_clone(update),
            Err(BroadcastStreamRecvError::Lagged(missed)) => {
                tracing::debug!(topic = %topics[i], missed, "subscriber fell behind; resyncing");
                // A resync needs at least the newest kline to carry on from.
                match hub
                    .subscribe(vec![topics[i].clone()], kline_history.max(1))
                    .await
                {
                    Ok(mut fresh) => {
                        let s = fresh.pop().expect("one topic asked, one returned");
                        streams.insert(i, BroadcastStream::new(s.updates));
                        s.snapshot
                    }
                    Err(_) => return,
                }
            }
        };
        if out.send(Ok(update)).await.is_err() {
            return;
        }
    }
}
