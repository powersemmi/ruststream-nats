//! The batch streams of [`NatsSubscriber`](super::NatsSubscriber): each fills the slot the
//! runtime lends, so a batch allocates nothing after the subscription starts.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use async_nats::Subscriber;
use async_nats::jetstream::consumer::pull::BatchError;
use async_nats::jetstream::{Context as JetStream, Message as Delivery};
use futures::Stream;
use pin_project_lite::pin_project;
use ruststream::BatchStream;
use tokio::time::{Instant, Sleep, sleep};
use tracing::warn;

#[cfg(feature = "testing")]
use crate::in_process::Consumer;
#[cfg(feature = "testing")]
use crate::message::JetStreamMessage;
use crate::{error::NatsError, message::NatsMessage};

use super::jetstream_message;
use super::pull::Pull;

/// How long a pull that only tops a batch up waits when nothing is left for it: the server answers
/// an empty pull when it expires, and the batch already holds messages. It matches the window a
/// Core NATS batch is closed in.
const TOP_UP_EXPIRES: Duration = Duration::from_millis(10);

/// The pause before a pull that failed with nothing gathered is asked again: it doubles up to the
/// longest one until a batch is handed over.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

pin_project! {
    /// One of two batch streams, chosen when the subscription opens its batches.
    #[project = SidesProjection]
    pub(super) enum Sides<Left, Right> {
        Left { #[pin] side: Left },
        Right { #[pin] side: Right },
    }
}

impl<Left, Right> Sides<Left, Right> {
    pub(super) const fn left(side: Left) -> Self {
        Self::Left { side }
    }

    pub(super) const fn right(side: Right) -> Self {
        Self::Right { side }
    }
}

impl<Slot, Left, Right> BatchStream<Slot> for Sides<Left, Right>
where
    Left: BatchStream<Slot>,
    Right: BatchStream<Slot, Error = Left::Error>,
{
    type Error = Left::Error;

    fn poll_fill(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slot: &mut Slot,
    ) -> Poll<Option<Result<(), Self::Error>>> {
        match self.project() {
            SidesProjection::Left { side } => side.poll_fill(cx, slot),
            SidesProjection::Right { side } => side.poll_fill(cx, slot),
        }
    }
}

pin_project! {
    /// `JetStream` batches: one batch is one pull request for at most `size` messages, or several
    /// where the consumer's `max_batch` is below `size`.
    ///
    /// The pull request in flight is held in place, and the messages it returns go straight into
    /// the lent slot, so a partial batch survives a dropped poll.
    pub(super) struct Pulls<Fetch, Fetching> {
        fetch: Fetch,
        #[pin]
        fetching: Option<Fetching>,
        #[pin]
        batch: Option<Pull<Subscriber>>,
        // What a delivery is acknowledged through.
        jetstream: JetStream,
        size: NonZeroUsize,
        // The most one request may ask for, the most one batch can hold unacknowledged, and what
        // the request in flight has yet to deliver.
        max_request: usize,
        max_held: usize,
        due: usize,
        // How long the first pull of a batch waits, and when that runs out.
        expires: Duration,
        deadline: Option<Instant>,
        // The pause after a failed pull and its length. Both live here because the runtime polls
        // for the next batch as soon as it has read an error, and dropping the stream ends them.
        #[pin]
        pause: Option<Sleep>,
        backoff: Duration,
    }
}

impl<Fetch, Fetching> Pulls<Fetch, Fetching>
where
    Fetch: FnMut(usize, Option<Duration>) -> Fetching,
    Fetching: Future<Output = Result<Pull<Subscriber>, BatchError>>,
{
    /// Batches of at most `size`, pulled by calls of `fetch` with the messages to ask for and,
    /// for a pull that tops a batch up, the longest it may wait. `max_batch` is the consumer's
    /// limit on one request and `max_ack_pending` its limit on unacknowledged messages, where
    /// zero or less means none. `expires` is how long a pull waits.
    pub(super) fn new(
        fetch: Fetch,
        jetstream: JetStream,
        expires: Duration,
        size: NonZeroUsize,
        max_batch: i64,
        max_ack_pending: i64,
    ) -> Self {
        let within = |limit| match usize::try_from(limit) {
            Ok(limit) if limit > 0 => limit.min(size.get()),
            _ => size.get(),
        };
        Self {
            fetch,
            fetching: None,
            batch: None,
            jetstream,
            size,
            max_request: within(max_batch),
            max_held: within(max_ack_pending),
            due: 0,
            expires,
            deadline: None,
            pause: None,
            backoff: Duration::ZERO,
        }
    }
}

impl<Fetch, Fetching> BatchStream<Vec<NatsMessage>> for Pulls<Fetch, Fetching>
where
    Fetch: FnMut(usize, Option<Duration>) -> Fetching,
    Fetching: Future<Output = Result<Pull<Subscriber>, BatchError>>,
{
    type Error = NatsError;

    fn poll_fill(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slot: &mut Vec<NatsMessage>,
    ) -> Poll<Option<Result<(), NatsError>>> {
        let mut this = self.project();
        loop {
            if let Some(batch) = this.batch.as_mut().as_pin_mut() {
                match ready!(batch.poll_next(cx)) {
                    Some(Ok(message)) => {
                        slot.push(jetstream_message(Delivery {
                            message,
                            context: this.jetstream.clone(),
                        }));
                        *this.due = this.due.saturating_sub(1);
                        if slot.len() < this.size.get() {
                            continue;
                        }
                    }
                    Some(Err(err)) if slot.is_empty() => {
                        this.batch.set(None);
                        hold_off(this.pause.as_mut(), this.backoff);
                        return Poll::Ready(Some(Err(NatsError::JetStream(Box::new(err)))));
                    }
                    Some(Err(err)) => warn!(
                        target: "ruststream::nats",
                        error = %err,
                        "jetstream fetch error mid-batch; delivering the partial batch",
                    ),
                    // An empty fetch means `expires` elapsed with nothing pending. Before that, the
                    // server ends it at once where the pulls already waiting would take all that is
                    // pending, and it would end the next one the same way.
                    None if slot.is_empty() => {
                        this.batch.set(None);
                        if this
                            .deadline
                            .is_some_and(|deadline| Instant::now() < deadline)
                        {
                            this.pause.set(Some(sleep(FIRST_PAUSE)));
                        }
                        continue;
                    }
                    // A request served in full says nothing about what is left. A trickle serves
                    // every one of them, so the first pull's wait bounds the gathering.
                    None if *this.due == 0
                        && slot.len() < *this.max_held
                        && this
                            .deadline
                            .is_none_or(|deadline| Instant::now() < deadline) =>
                    {
                        this.batch.set(None);
                        continue;
                    }
                    None => {}
                }
                this.batch.set(None);
                *this.backoff = Duration::ZERO;
                return Poll::Ready(Some(Ok(())));
            }
            let Some(fetching) = this.fetching.as_mut().as_pin_mut() else {
                if let Some(pause) = this.pause.as_mut().as_pin_mut() {
                    ready!(pause.poll(cx));
                    this.pause.set(None);
                }
                if slot.is_empty() {
                    *this.deadline = Instant::now().checked_add(*this.expires);
                }
                // The server holds a request it cannot serve in full until it expires, so one asks
                // for no more than the consumer may leave unacknowledged.
                *this.due = (*this.max_held - slot.len()).min(*this.max_request);
                let at_most = (!slot.is_empty()).then_some(TOP_UP_EXPIRES);
                this.fetching.set(Some((this.fetch)(*this.due, at_most)));
                continue;
            };
            let fetched = ready!(fetching.poll(cx));
            this.fetching.set(None);
            match fetched {
                Ok(batch) => this.batch.set(Some(batch)),
                Err(err) if !slot.is_empty() => {
                    warn!(
                        target: "ruststream::nats",
                        error = %err,
                        "jetstream fetch error mid-batch; delivering the partial batch",
                    );
                    *this.backoff = Duration::ZERO;
                    return Poll::Ready(Some(Ok(())));
                }
                Err(err) => {
                    hold_off(this.pause.as_mut(), this.backoff);
                    return Poll::Ready(Some(Err(NatsError::JetStream(Box::new(err)))));
                }
            }
        }
    }
}

/// Starts the pause the next pull waits out, twice as long as the one before.
fn hold_off(mut pause: Pin<&mut Option<Sleep>>, backoff: &mut Duration) {
    *backoff = (*backoff * 2).clamp(FIRST_PAUSE, LONGEST_PAUSE);
    pause.set(Some(sleep(*backoff)));
}

/// Batches no pull may be sent for: the reason comes out of the first fill, and the stream ends.
pub(super) struct Refused(Option<NatsError>);

impl Refused {
    pub(super) const fn new(reason: NatsError) -> Self {
        Self(Some(reason))
    }
}

impl BatchStream<Vec<NatsMessage>> for Refused {
    type Error = NatsError;

    fn poll_fill(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _slot: &mut Vec<NatsMessage>,
    ) -> Poll<Option<Result<(), NatsError>>> {
        Poll::Ready(self.get_mut().0.take().map(Err))
    }
}

/// `JetStream` batches of the in-process transport: a fetch hands over what the consumer has, up
/// to `size`, and waits only for the first message, as a pull request does.
#[cfg(feature = "testing")]
pub(super) struct InProcessPulls<'a> {
    consumer: &'a mut Consumer,
    size: NonZeroUsize,
}

#[cfg(feature = "testing")]
impl<'a> InProcessPulls<'a> {
    pub(super) const fn new(consumer: &'a mut Consumer, size: NonZeroUsize) -> Self {
        Self { consumer, size }
    }
}

#[cfg(feature = "testing")]
impl BatchStream<Vec<NatsMessage>> for InProcessPulls<'_> {
    type Error = NatsError;

    fn poll_fill(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slot: &mut Vec<NatsMessage>,
    ) -> Poll<Option<Result<(), NatsError>>> {
        let this = self.get_mut();
        while slot.len() < this.size.get() {
            match this.consumer.poll_next(cx) {
                Poll::Ready(Some(delivery)) => slot.push(NatsMessage::JetStream(Box::new(
                    JetStreamMessage::in_process(delivery),
                ))),
                Poll::Ready(None) if slot.is_empty() => return Poll::Ready(None),
                Poll::Pending if slot.is_empty() => return Poll::Pending,
                Poll::Ready(None) | Poll::Pending => break,
            }
        }
        Poll::Ready(Some(Ok(())))
    }
}
