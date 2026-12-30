//! The question a subscription puts to the server about its consumer, and what a batch
//! subscription does with the answer.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use async_nats::jetstream::consumer::{Info, PullConsumer};
use async_nats::jetstream::context::ConsumerInfoErrorKind;
use pin_project_lite::pin_project;
use tokio::time::{Instant, timeout};
use tracing::warn;

use crate::message::NatsMessage;

/// How long the server is given to answer, and how long the pull sent beside a question waits.
pub(super) const ASK_FOR: Duration = Duration::from_secs(1);

/// What the server said about a consumer.
pub(super) enum Answer {
    Info(Box<Info>),
    /// There is no such consumer, or no such stream.
    Gone,
    /// The question was refused, or nothing came in time.
    Unanswered,
}

/// Reads `consumer` from the server, giving it `within` to answer.
///
/// An answer that does not come is logged with the right it takes: the caller does not ask again.
pub(super) async fn ask(consumer: &PullConsumer, within: Duration) -> Answer {
    let failure = match timeout(within, consumer.get_info()).await {
        Ok(Ok(info)) => return Answer::Info(Box::new(info)),
        Ok(Err(err))
            if matches!(
                err.kind(),
                ConsumerInfoErrorKind::NotFound | ConsumerInfoErrorKind::StreamNotFound
            ) =>
        {
            return Answer::Gone;
        }
        Ok(Err(err)) => err.to_string(),
        Err(_) => "no answer in time".to_owned(),
    };
    let info = consumer.cached_info();
    let (stream, consumer) = (info.stream_name.as_str(), info.name.as_str());
    warn!(
        target: "ruststream::nats",
        stream,
        consumer,
        error = failure,
        "cannot ask the server about the consumer, and the subscription does not ask again: the \
         question takes the right to publish to `$JS.API.CONSUMER.INFO.{stream}.{consumer}`",
    );
    Answer::Unanswered
}

pin_project! {
    /// What a batch subscription asks about its consumer once it found nothing to take: whether
    /// the queue is empty. At most one question is sent in a `pull_expires`, and none after one
    /// went unanswered.
    pub(super) struct Question<'a, Ask, Asking> {
        ask: Ask,
        #[pin]
        asking: Option<Asking>,
        // Lives in the subscription, so that a batch stream opened again stays silent.
        may_ask: &'a mut bool,
        asked: Option<Instant>,
        // The stream sequence the consumer had reached when it was said to have nothing left.
        empty_at: Option<u64>,
        // The last one received since the question was sent: an older answer does not count.
        seen: u64,
    }
}

impl<'a, Ask, Asking> Question<'a, Ask, Asking>
where
    Ask: FnMut() -> Asking,
    Asking: Future<Output = Answer>,
{
    pub(super) const fn new(ask: Ask, may_ask: &'a mut bool) -> Self {
        Self {
            ask,
            asking: None,
            may_ask,
            asked: None,
            empty_at: None,
            seen: 0,
        }
    }

    /// Makes a question unless one was made within `every`, and says whether it did. It is sent by
    /// the first [`poll`](Self::poll).
    pub(super) fn put(self: Pin<&mut Self>, every: Duration) -> bool {
        let mut this = self.project();
        if !**this.may_ask
            || this.asking.is_some()
            || this.asked.is_some_and(|asked| asked.elapsed() < every)
        {
            return false;
        }
        *this.asked = Some(Instant::now());
        *this.seen = 0;
        this.asking.set(Some((this.ask)()));
        true
    }

    /// Takes the answer of an open question if it has come.
    pub(super) fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) {
        let mut this = self.project();
        let Some(asking) = this.asking.as_mut().as_pin_mut() else {
            return;
        };
        let Poll::Ready(answer) = asking.poll(cx) else {
            return;
        };
        this.asking.set(None);
        match answer {
            Answer::Info(info) => {
                let reached = info.delivered.stream_sequence;
                *this.empty_at =
                    (info.num_pending == 0 && reached >= *this.seen).then_some(reached);
            }
            Answer::Gone => {}
            Answer::Unanswered => **this.may_ask = false,
        }
    }

    /// Tells the question what a batch brought: an answer from before its last message says
    /// nothing of the queue as it is.
    pub(super) fn received(self: Pin<&mut Self>, batch: &[NatsMessage]) {
        let this = self.project();
        if this.asking.is_none() && this.empty_at.is_none() {
            return;
        }
        let Some(NatsMessage::JetStream(last)) = batch.last() else {
            return;
        };
        let last = last.metadata().map_or(0, |info| info.stream_sequence);
        *this.seen = (*this.seen).max(last);
        *this.empty_at = this.empty_at.filter(|reached| *reached >= last);
    }

    /// Whether an answer found the queue empty and nothing has said otherwise since; it counts
    /// once.
    pub(super) fn take_empty(self: Pin<&mut Self>) -> bool {
        self.project().empty_at.take().is_some()
    }
}
