//! The batch streams of [`NatsSubscriber`](super::NatsSubscriber): each fills the slot the
//! runtime lends, so a batch allocates nothing after the subscription starts.

use std::fmt::Display;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use async_nats::Message;
use async_nats::jetstream::consumer::Info;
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

use super::ask::{ASK_FOR, Answer, Question};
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
    /// Whether nothing came for that reason the server is asked, beside a wait for one message
    /// that is then no longer than [`ASK_FOR`]. An answer that nothing is pending makes the next
    /// wait one for the whole batch. See [`Question`].
    ///
    /// The pull request in flight is held in place, and the messages it returns go straight into
    /// the lent slot, so a partial batch survives a dropped poll.
    pub(super) struct Pulls<'a, Fetch, Fetching, Answers, Ask, Asking> {
        fetch: Fetch,
        #[pin]
        fetching: Option<Fetching>,
        #[pin]
        batch: Option<Pull<Answers>>,
        #[pin]
        question: Question<'a, Ask, Asking>,
        // Whether the pull in flight waits less than a wait does, because a question went with it.
        short: bool,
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

impl<'a, Fetch, Fetching, Answers, Ask, Asking> Pulls<'a, Fetch, Fetching, Answers, Ask, Asking>
where
    Fetch: FnMut(usize, Option<Duration>) -> Fetching,
    Fetching: Future<Output = Result<Pull<Answers>, BatchError>>,
    Ask: FnMut() -> Asking,
    Asking: Future<Output = Answer>,
{
    /// Batches of at most `size`, pulled by calls of `fetch` with the messages to ask for and,
    /// for a pull that waits less than the others, the longest it may wait. `consumer` is what the
    /// server said about the consumer when the subscription was opened, and `expires` how long a
    /// pull waits.
    pub(super) fn new(
        fetch: Fetch,
        jetstream: JetStream,
        expires: Duration,
        size: NonZeroUsize,
        consumer: &Info,
        question: Question<'a, Ask, Asking>,
    ) -> Self {
        let within = |limit| match usize::try_from(limit) {
            Ok(limit) if limit > 0 => limit.min(size.get()),
            _ => size.get(),
        };
        Self {
            fetch,
            fetching: None,
            batch: None,
            question,
            short: false,
            jetstream,
            size,
            // Zero or less means no limit.
            max_request: within(consumer.config.max_batch),
            max_held: within(consumer.config.max_ack_pending),
            due: 0,
            before: 0,
            opening: Opening::knowing(consumer.num_pending == 0),
            expires,
            deadline: None,
            pause: None,
            backoff: Duration::ZERO,
        }
    }
}

impl<Fetch, Fetching, Answers, Ask, Asking> BatchStream<Vec<NatsMessage>>
    for Pulls<'_, Fetch, Fetching, Answers, Ask, Asking>
where
    Fetch: FnMut(usize, Option<Duration>) -> Fetching,
    Fetching: Future<Output = Result<Pull<Answers>, BatchError>>,
    Answers: Stream<Item = Message> + Unpin,
    Ask: FnMut() -> Asking,
    Asking: Future<Output = Answer>,
{
    type Error = NatsError;

    fn poll_fill(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slot: &mut Vec<NatsMessage>,
    ) -> Poll<Option<Result<(), NatsError>>> {
        let mut this = self.project();
        loop {
            // A question is made and answered between batches, so a delivery does not pay for it.
            if slot.is_empty() {
                this.question.as_mut().poll(cx);
            }
            if let Some(mut batch) = this.batch.as_mut().as_pin_mut() {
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
                    Some(Err(err)) => cut_short(&err),
                    None if slot.is_empty() => {
                        this.batch.set(None);
                        match *this.opening {
                            Opening::Look => *this.opening = Opening::WaitForOne,
                            // A wait ends before `expires` where the pulls already waiting would
                            // take all that is pending, and the next one would end the same way.
                            Opening::WaitForBatch | Opening::WaitForOne => {
                                if !*this.short
                                    && this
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
                this.question.as_mut().received(slot);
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
                let at_most;
                (at_most, *this.short) = if slot.is_empty() {
                    let question = this.question.as_mut();
                    first_pull(this.opening, question, *this.expires, this.due)
                } else {
                    (Some(TOP_UP_EXPIRES), false)
                };
                *this.before = slot.len();
                this.fetching.set(Some((this.fetch)(*this.due, at_most)));
                continue;
            };
            let fetched = ready!(fetching.poll(cx));
            this.fetching.set(None);
            match fetched {
                Ok(batch) => this.batch.set(Some(batch)),
                Err(err) if !slot.is_empty() => {
                    cut_short(&err);
                    *this.backoff = Duration::ZERO;
                    *this.opening = Opening::knowing(drained(slot));
                    this.question.as_mut().received(slot);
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

/// The first pull of an empty batch: the longest it waits when that is not a whole wait, and
/// whether it is the short one sent beside a question. `due` is what it asks for.
fn first_pull<Ask, Asking>(
    opening: &mut Opening,
    mut question: Pin<&mut Question<'_, Ask, Asking>>,
    expires: Duration,
    due: &mut usize,
) -> (Option<Duration>, bool)
where
    Ask: FnMut() -> Asking,
    Asking: Future<Output = Answer>,
{
    if question.as_mut().take_empty() {
        *opening = Opening::WaitForBatch;
    }
    match *opening {
        Opening::Look => (Some(TOP_UP_EXPIRES), false),
        Opening::WaitForBatch => (None, false),
        Opening::WaitForOne => {
            *due = 1;
            let asking = question.put(expires);
            (asking.then_some(ASK_FOR), asking)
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

/// Logs a pull that failed with messages already gathered, which are handed over.
fn cut_short(err: &dyn Display) {
    warn!(
        target: "ruststream::nats",
        error = %err,
        "jetstream fetch error mid-batch; delivering the partial batch",
    );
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

#[cfg(test)]
// The futures of these tests stay on the thread of their runtime.
#[allow(clippy::future_not_send)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::future::{Ready, pending, ready as done};
    use std::pin::{Pin, pin};

    use async_nats::{ConnectOptions, StatusCode, jetstream};
    use futures::FutureExt;
    use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
    use futures::future::{BoxFuture, poll_fn};
    use serde_json::json;
    use tokio::time::timeout;

    use super::*;

    const EXPIRES: Duration = Duration::from_secs(5);
    const SIZE: usize = 25;

    /// The pulls the subscription sent: how many messages each asked for, the longest it was to
    /// wait, and where its answers go.
    type Sent = RefCell<Vec<(usize, Option<Duration>, UnboundedSender<Message>)>>;

    /// The server of the pulls: a top-up with nothing to bring is closed at once, any other pull
    /// when its time is over.
    fn serve(
        sent: &Sent,
    ) -> impl FnMut(usize, Option<Duration>) -> Ready<Result<Pull<Answers>, BatchError>> + '_ {
        |max, at_most| {
            let (server, answers) = unbounded();
            let expires = at_most.map_or(EXPIRES, |at_most| at_most.min(EXPIRES));
            if at_most == Some(TOP_UP_EXPIRES) {
                let _ = server.unbounded_send(status(StatusCode::NOT_FOUND));
            } else {
                let closing = server.clone();
                tokio::spawn(async move {
                    sleep(expires).await;
                    let _ = closing.unbounded_send(status(StatusCode::TIMEOUT));
                });
            }
            sent.borrow_mut().push((max, at_most, server));
            done(Ok(Pull::new(answers, max, expires, EXPIRES)))
        }
    }

    type Answers = UnboundedReceiver<Message>;

    fn status(status: StatusCode) -> Message {
        Message {
            subject: "inbox".into(),
            reply: None,
            payload: "".into(),
            headers: None,
            status: Some(status),
            description: None,
            length: 0,
        }
    }

    /// The message of stream sequence `seq`, `pending` more being left behind it.
    fn message(seq: u64, pending: u64) -> Message {
        Message {
            subject: "orders".into(),
            reply: Some(format!("$JS.ACK.ORDERS.worker.1.{seq}.{seq}.1.{pending}").into()),
            payload: "".into(),
            headers: None,
            status: None,
            description: None,
            length: 0,
        }
    }

    /// What the server says of a consumer with `pending` messages to deliver, having delivered
    /// up to the stream sequence `reached`.
    fn consumer(pending: u64, reached: u64) -> Box<Info> {
        let sequence = json!({ "consumer_seq": reached, "stream_seq": reached });
        Box::new(
            serde_json::from_value(json!({
                "stream_name": "ORDERS",
                "name": "worker",
                "created": "2026-01-01T00:00:00Z",
                "config": { "deliver_policy": "all", "ack_policy": "explicit",
                    "replay_policy": "instant" },
                "delivered": sequence,
                "ack_floor": sequence,
                "num_ack_pending": 0,
                "num_redelivered": 0,
                "num_waiting": 0,
                "num_pending": pending,
            }))
            .expect("a consumer's description"),
        )
    }

    /// A client of no server: the deliveries only keep its context.
    async fn context() -> JetStream {
        let client = ConnectOptions::new()
            .retry_on_initial_connect()
            .connect("127.0.0.1:1")
            .await
            .expect("the client waits for its server");
        jetstream::new(client)
    }

    fn batches<'a, Ask, Asking>(
        sent: &'a Sent,
        jetstream: JetStream,
        ask: Ask,
        may_ask: &'a mut bool,
    ) -> impl BatchStream<Vec<NatsMessage>, Error = NatsError> + 'a
    where
        Ask: FnMut() -> Asking + 'a,
        Asking: Future<Output = Answer> + 'a,
    {
        // Messages are pending, so the first request is a look.
        opened_on(5, sent, jetstream, ask, may_ask)
    }

    /// The batches of a subscription that opens on a consumer with `pending` messages to deliver.
    fn opened_on<'a, Ask, Asking>(
        pending: u64,
        sent: &'a Sent,
        jetstream: JetStream,
        ask: Ask,
        may_ask: &'a mut bool,
    ) -> impl BatchStream<Vec<NatsMessage>, Error = NatsError> + 'a
    where
        Ask: FnMut() -> Asking + 'a,
        Asking: Future<Output = Answer> + 'a,
    {
        Pulls::new(
            serve(sent),
            jetstream,
            EXPIRES,
            NonZeroUsize::new(SIZE).expect("not zero"),
            &consumer(pending, 0),
            Question::new(ask, may_ask),
        )
    }

    /// The next batch's size, if one comes within `wait`.
    async fn next<B>(batches: &mut Pin<&mut B>, wait: Duration) -> Option<usize>
    where
        B: BatchStream<Vec<NatsMessage>, Error = NatsError>,
    {
        let mut slot = Vec::new();
        let filled = timeout(
            wait,
            poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)),
        )
        .await;
        filled.ok().map(|filled| {
            filled.expect("the stream ended").expect("a pull failed");
            slot.len()
        })
    }

    /// Hands `answer` to the pull sent last.
    fn deliver(sent: &Sent, answer: Message) {
        let pulls = sent.borrow();
        let (.., server) = pulls.last().expect("a pull was sent");
        server.unbounded_send(answer).expect("the pull is open");
    }

    fn asked(sent: &Sent) -> Vec<(usize, Option<Duration>)> {
        sent.borrow()
            .iter()
            .map(|(max, at_most, _)| (*max, *at_most))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_without_an_answer_is_made_once_and_messages_still_come() {
        let (sent, questions, mut may_ask) = (Sent::default(), Cell::new(0), true);
        {
            let ask = || {
                questions.set(questions.get() + 1);
                done(Answer::Unanswered)
            };
            let mut batches = pin!(batches(&sent, context().await, ask, &mut may_ask));
            assert_eq!(next(&mut batches, EXPIRES * 6).await, None);
            assert_eq!(questions.get(), 1);

            deliver(&sent, message(1, 0));
            assert_eq!(next(&mut batches, EXPIRES).await, Some(1));
        }
        assert!(!may_ask, "a stream opened again would ask");
        // The pull beside the question is the short one, the others wait in full.
        assert_eq!(
            asked(&sent)[..3],
            [(SIZE, Some(TOP_UP_EXPIRES)), (1, Some(ASK_FOR)), (1, None)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_is_made_at_most_once_in_pull_expires() {
        let (sent, questions, mut may_ask) = (Sent::default(), Cell::new(0), true);
        let ask = || {
            questions.set(questions.get() + 1);
            done(Answer::Info(consumer(3, 0)))
        };
        let mut batches = pin!(batches(&sent, context().await, ask, &mut may_ask));

        assert_eq!(next(&mut batches, EXPIRES * 6).await, None);

        // Every other wait of 5 s goes with a question, its own pull being of 1 s.
        assert!(
            (3..=6).contains(&questions.get()),
            "{} questions in 30 s",
            questions.get()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_is_handed_over_while_the_question_is_open() {
        let (sent, mut may_ask) = (Sent::default(), true);
        let mut batches = pin!(batches(
            &sent,
            context().await,
            pending::<Answer>,
            &mut may_ask
        ));
        assert_eq!(next(&mut batches, ASK_FOR / 2).await, None);

        deliver(&sent, message(1, 0));

        assert_eq!(next(&mut batches, Duration::ZERO).await, Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_that_leaves_nothing_behind_is_followed_by_a_whole_wait() {
        let (sent, mut may_ask) = (Sent::default(), true);
        let mut batches = pin!(batches(
            &sent,
            context().await,
            pending::<Answer>,
            &mut may_ask
        ));
        // The look finds nothing, and the wait that follows is for one message.
        assert_eq!(next(&mut batches, ASK_FOR / 2).await, None);
        deliver(&sent, message(1, 0));
        assert_eq!(next(&mut batches, Duration::ZERO).await, Some(1));
        assert_eq!(next(&mut batches, ASK_FOR / 2).await, None);

        assert_eq!(
            asked(&sent),
            [
                (SIZE, Some(TOP_UP_EXPIRES)),
                (1, Some(ASK_FOR)),
                (SIZE, None)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_consumer_is_waited_on_in_full_and_again_once_the_queue_runs_out() {
        let (sent, mut may_ask) = (Sent::default(), true);
        let mut batches = pin!(opened_on(
            0,
            &sent,
            context().await,
            pending::<Answer>,
            &mut may_ask
        ));
        assert_eq!(next(&mut batches, EXPIRES / 2).await, None);
        // Its last message says more is pending: only the server's close says the queue ran out.
        deliver(&sent, message(1, 5));
        deliver(&sent, status(StatusCode::NOT_FOUND));
        assert_eq!(next(&mut batches, Duration::ZERO).await, Some(1));
        assert_eq!(next(&mut batches, EXPIRES / 2).await, None);

        assert_eq!(asked(&sent), [(SIZE, None), (SIZE, None)]);
    }

    /// The pulls sent when a consumer is said to have nothing pending, having delivered up to
    /// `reached`, `answered` after the question, and the message of stream sequence 4 comes a
    /// tenth of [`ASK_FOR`] after it.
    async fn pulls_after_an_empty_answer(
        reached: u64,
        answered: Duration,
    ) -> Vec<(usize, Option<Duration>)> {
        let (sent, mut may_ask) = (Sent::default(), true);
        let ask = move || -> BoxFuture<'static, Answer> {
            async move {
                sleep(answered).await;
                Answer::Info(consumer(0, reached))
            }
            .boxed()
        };
        let mut batches = pin!(batches(&sent, context().await, ask, &mut may_ask));
        assert_eq!(next(&mut batches, ASK_FOR / 10).await, None);
        deliver(&sent, message(4, 2));
        assert_eq!(next(&mut batches, Duration::ZERO).await, Some(1));
        assert_eq!(next(&mut batches, EXPIRES + ASK_FOR).await, None);
        asked(&sent)
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_answer_counts_unless_a_later_message_came() {
        let look = (SIZE, Some(TOP_UP_EXPIRES));
        let short = (1, Some(ASK_FOR));
        // The batch of the one message asks for the rest.
        let top_up = (SIZE - 1, Some(TOP_UP_EXPIRES));
        let one = (1, None);
        let whole = (SIZE, None);

        // The answer comes before the message or after its batch. One that knows of the message
        // makes the next wait one for the whole batch.
        let (before, after) = (ASK_FOR / 20, ASK_FOR / 2);
        assert_eq!(
            pulls_after_an_empty_answer(4, before).await[..4],
            [look, short, top_up, whole]
        );
        assert_eq!(
            pulls_after_an_empty_answer(4, after).await[..6],
            [look, short, top_up, look, one, whole]
        );
        // One that does not is dropped: the wait is for one message, and the next question is due.
        for answered in [before, after] {
            assert_eq!(
                pulls_after_an_empty_answer(3, answered).await[..6],
                [look, short, top_up, look, one, short],
                "answered after {answered:?}"
            );
        }
    }
}
