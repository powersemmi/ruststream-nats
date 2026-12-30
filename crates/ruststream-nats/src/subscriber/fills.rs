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
    /// `JetStream` batches of at most `size` messages, gathered from pull requests.
    ///
    /// A batch asks for what is there, and again while that brings messages and the queue is not
    /// known to have run out. A request that brings nothing ends it. An empty batch waits for the
    /// whole of itself when the queue is known to be empty, and for one message otherwise: the
    /// messages are there and something, such as `max_ack_pending`, keeps them back.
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
        // What the batch held when the request in flight was sent.
        before: usize,
        opening: Opening,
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
    /// zero or less means none. `expires` is how long a pull waits, and `drained` whether the
    /// consumer had nothing left to deliver when the subscription was opened.
    pub(super) fn new(
        fetch: Fetch,
        jetstream: JetStream,
        expires: Duration,
        size: NonZeroUsize,
        max_batch: i64,
        max_ack_pending: i64,
        drained: bool,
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
            before: 0,
            opening: Opening::knowing(drained),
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
                let mut batch = batch;
                match ready!(batch.as_mut().poll_next(cx)) {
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
                    None if slot.is_empty() => {
                        this.batch.set(None);
                        match *this.opening {
                            Opening::Look => *this.opening = Opening::WaitForOne,
                            // A wait ends before `expires` where the pulls already waiting would
                            // take all that is pending, and the next one would end the same way.
                            Opening::WaitForBatch | Opening::WaitForOne => {
                                if this
                                    .deadline
                                    .is_some_and(|deadline| Instant::now() < deadline)
                                {
                                    this.pause.set(Some(sleep(FIRST_PAUSE)));
                                }
                            }
                        }
                        continue;
                    }
                    None => {}
                }
                // The server closes a pull the queue ran out on, but not one served in full:
                // there the last message says what is left.
                let empty = batch.ran_out() || drained(slot);
                this.batch.set(None);
                // The request brought something, more may be there and the batch is short: ask
                // for the rest.
                if !empty
                    && slot.len() > *this.before
                    && slot.len() < *this.max_held
                    && slot.len() < this.size.get()
                    && this
                        .deadline
                        .is_none_or(|deadline| Instant::now() < deadline)
                {
                    continue;
                }
                *this.backoff = Duration::ZERO;
                *this.opening = Opening::knowing(empty);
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
                let mut at_most = Some(TOP_UP_EXPIRES);
                if slot.is_empty() {
                    match *this.opening {
                        Opening::Look => {}
                        Opening::WaitForBatch => at_most = None,
                        Opening::WaitForOne => (*this.due, at_most) = (1, None),
                    }
                }
                *this.before = slot.len();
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
                    *this.opening = Opening::knowing(drained(slot));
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

/// The request an empty batch starts with.
#[derive(Clone, Copy)]
enum Opening {
    /// Ask for what is there, without waiting for more.
    Look,
    /// The queue is empty: wait for the whole batch.
    WaitForBatch,
    /// A look brought nothing: wait for one message.
    WaitForOne,
}

impl Opening {
    /// What the next empty batch starts with, `empty` being whether the queue is known to be.
    const fn knowing(empty: bool) -> Self {
        if empty {
            Self::WaitForBatch
        } else {
            Self::Look
        }
    }
}

/// Whether the last message of a batch says nothing is left for the consumer. A redelivered one
/// says nothing about the others that wait to be redelivered.
fn drained(slot: &[NatsMessage]) -> bool {
    let Some(NatsMessage::JetStream(last)) = slot.last() else {
        return false;
    };
    last.metadata()
        .is_some_and(|info| info.delivered == 1 && info.pending == 0)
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
