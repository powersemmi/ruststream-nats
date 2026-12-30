//! One pull request's answers, read by the crate itself: a pull goes on while its messages arrive.
//!
//! The client's own reader times a pull from the moment it was sent and checks that time before
//! the messages it has received.

use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use async_nats::jetstream::consumer::PullConsumer;
use async_nats::jetstream::consumer::pull::{BatchConfig, BatchError};
use async_nats::{Client, Message, StatusCode, Subject, Subscriber};
use futures::{Stream, StreamExt};
use pin_project_lite::pin_project;
use thiserror::Error;
use tokio::time::{Instant, Sleep, sleep_until};

/// How long past a subscription's `pull_expires` silence ends a pull: the server answers an expired
/// pull, so this is for a server that does not answer at all.
const GRACE: Duration = Duration::from_secs(5);

/// A status that ends a pull the server has refused or cut short.
#[derive(Debug, Error)]
#[error("error while processing messages from the stream: {status}, {description:?}")]
pub(super) struct PullError {
    pub(super) status: StatusCode,
    pub(super) description: Option<String>,
}

pin_project! {
    /// The answers to one pull request, ending once as many messages as it asked for have come,
    /// the server says there are no more, or nothing has come for `pull_expires` and [`GRACE`].
    pub(super) struct Pull<Answers> {
        answers: Answers,
        asked: usize,
        due: usize,
        expires: Duration,
        quiet: Duration,
        requested: Instant,
        // Whether a message has come since the silence was last counted: the clock is read only
        // once the answers run out, not for each message.
        heard: bool,
        #[pin]
        silence: Option<Sleep>,
        ran_out: bool,
        done: bool,
    }
}

/// Sends a pull request for at most `batch` messages that the server holds for `expires`, and
/// returns its answers. `pull_expires` is what the subscription waits for at most: a message on its
/// way over a slow link takes as long whatever this pull's own `expires` is.
pub(super) async fn open(
    consumer: &PullConsumer,
    client: &Client,
    batch: usize,
    expires: Duration,
    pull_expires: Duration,
) -> Result<Pull<Subscriber>, BatchError> {
    let inbox = Subject::from(client.new_inbox());
    let answers = client.subscribe(inbox.clone()).await?;
    // Made before the request is sent, so its age is never short of what the server counts.
    let pull = Pull::new(answers, batch, expires, pull_expires);
    let request = BatchConfig {
        batch,
        expires: Some(expires),
        no_wait: true,
        ..BatchConfig::default()
    };
    consumer.request_batch(request, inbox).await?;
    Ok(pull)
}

impl<Answers> Pull<Answers> {
    pub(super) fn new(
        answers: Answers,
        batch: usize,
        expires: Duration,
        pull_expires: Duration,
    ) -> Self {
        Self {
            answers,
            asked: batch,
            due: batch,
            expires,
            quiet: pull_expires.saturating_add(GRACE),
            requested: Instant::now(),
            heard: false,
            silence: None,
            ran_out: false,
            done: false,
        }
    }
}

impl<Answers> Pull<Answers> {
    /// Whether the pull brought messages and the server then closed it because the queue had run
    /// out: with `404 No Messages`, or, before server 2.12.4, with the status of an expiry ahead
    /// of the expiry. A pull `max_ack_pending` stops is closed only when it expires.
    pub(super) const fn ran_out(&self) -> bool {
        self.ran_out
    }

    /// The messages the pull asked for and how long the server was to hold it.
    pub(super) const fn request(&self) -> (usize, Duration) {
        (self.asked, self.expires)
    }
}

impl<Answers> Stream for Pull<Answers>
where
    Answers: Stream<Item = Message> + Unpin,
{
    type Item = Result<Message, PullError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if *this.done || *this.due == 0 {
            return Poll::Ready(None);
        }
        // What has been received goes first: only empty answers are measured against the time.
        loop {
            let Poll::Ready(answer) = this.answers.poll_next_unpin(cx) else {
                break;
            };
            let Some(message) = answer else {
                *this.done = true;
                return Poll::Ready(None);
            };
            match message.status.unwrap_or(StatusCode::OK) {
                StatusCode::OK => {
                    *this.due -= 1;
                    *this.heard = true;
                    return Poll::Ready(Some(Ok(message)));
                }
                StatusCode::IDLE_HEARTBEAT => {}
                status @ (StatusCode::NOT_FOUND | StatusCode::TIMEOUT) => {
                    *this.done = true;
                    *this.ran_out = *this.due < *this.asked
                        && (status == StatusCode::NOT_FOUND
                            || this.requested.elapsed() < *this.expires);
                    return Poll::Ready(None);
                }
                status => {
                    *this.done = true;
                    return Poll::Ready(Some(Err(PullError {
                        status,
                        description: message.description,
                    })));
                }
            }
        }
        if *this.heard || this.silence.is_none() {
            let from = if *this.heard {
                Instant::now()
            } else {
                *this.requested
            };
            *this.heard = false;
            // A wait past the end of time is one nothing ends.
            let Some(until) = from.checked_add(*this.quiet) else {
                return Poll::Pending;
            };
            match this.silence.as_mut().as_pin_mut() {
                Some(silence) => silence.reset(until),
                None => this.silence.set(Some(sleep_until(until))),
            }
        }
        if let Some(silence) = this.silence.as_mut().as_pin_mut() {
            ready!(silence.poll(cx));
        }
        *this.done = true;
        Poll::Ready(None)
    }
}

#[cfg(test)]
mod tests {
    use futures::channel::mpsc::{UnboundedSender, unbounded};
    use futures::{FutureExt, StreamExt};
    use tokio::time::advance;

    use super::*;

    const EXPIRES: Duration = Duration::from_secs(1);

    fn answer(status: Option<StatusCode>, payload: &'static str) -> Message {
        Message {
            subject: "orders".into(),
            reply: None,
            payload: payload.into(),
            headers: None,
            status,
            description: status.map(|_| "why".to_owned()),
            length: payload.len(),
        }
    }

    fn pull(
        batch: usize,
    ) -> (
        UnboundedSender<Message>,
        Pin<Box<Pull<impl Stream<Item = Message> + Unpin>>>,
    ) {
        let (server, answers) = unbounded();
        (
            server,
            Box::pin(Pull::new(answers, batch, EXPIRES, EXPIRES)),
        )
    }

    fn send(server: &UnboundedSender<Message>, answer: Message) {
        server.unbounded_send(answer).expect("the pull is open");
    }

    /// The payload of the message the pull has at hand.
    fn at_hand(pull: &mut (impl Stream<Item = Result<Message, PullError>> + Unpin)) -> String {
        let message = pull
            .next()
            .now_or_never()
            .expect("the pull has nothing at hand")
            .expect("the pull ended")
            .expect("the pull was refused");
        String::from_utf8_lossy(&message.payload).into_owned()
    }

    #[tokio::test(start_paused = true)]
    async fn what_was_received_is_handed_over_after_the_silence_ran_out() {
        let (server, mut pull) = pull(5);
        assert!(pull.next().now_or_never().is_none());

        for payload in ["a", "b", "c"] {
            send(&server, answer(None, payload));
        }
        advance(Duration::from_secs(60)).await;

        assert_eq!(at_hand(&mut pull), "a");
        assert_eq!(at_hand(&mut pull), "b");
        assert_eq!(at_hand(&mut pull), "c");
        // The silence is counted again from the last of them.
        assert!(pull.next().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn silence_is_counted_from_the_last_message() {
        let (server, mut pull) = pull(5);
        let started = Instant::now();
        assert!(pull.next().now_or_never().is_none());

        advance(Duration::from_secs(4)).await;
        send(&server, answer(Some(StatusCode::OK), "a"));
        assert_eq!(at_hand(&mut pull), "a");

        assert!(pull.next().await.is_none());
        assert_eq!(started.elapsed(), Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pull_never_answered_ends_after_expires_and_the_grace() {
        let (_server, mut pull) = pull(5);
        let started = Instant::now();

        assert!(pull.next().await.is_none());
        assert_eq!(started.elapsed(), Duration::from_secs(6));
    }

    #[tokio::test(start_paused = true)]
    async fn a_short_pull_is_silent_for_as_long_as_a_whole_one() {
        let (_server, answers) = unbounded();
        let short = Duration::from_millis(10);
        let mut pull = Box::pin(Pull::new(answers, 5, short, EXPIRES));
        let started = Instant::now();

        assert!(pull.next().await.is_none());
        assert_eq!(started.elapsed(), Duration::from_secs(6));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pull_served_in_full_ends_at_once() {
        let (server, mut pull) = pull(1);
        send(&server, answer(None, "a"));

        assert_eq!(at_hand(&mut pull), "a");
        assert!(pull.next().now_or_never().expect("it waits").is_none());
    }

    #[tokio::test]
    async fn no_more_messages_ends_the_pull_and_a_heartbeat_does_not() {
        for end in [StatusCode::NOT_FOUND, StatusCode::TIMEOUT] {
            let (server, mut pull) = pull(5);
            send(&server, answer(Some(StatusCode::IDLE_HEARTBEAT), ""));
            send(&server, answer(None, "a"));
            send(&server, answer(Some(end), ""));
            send(&server, answer(None, "late"));

            assert_eq!(at_hand(&mut pull), "a");
            assert!(pull.next().now_or_never().expect("it waits").is_none());
        }
    }

    /// A pull of five that got one message and was then closed with `status`, `after` it was sent.
    async fn closed(status: StatusCode, after: Duration) -> bool {
        let (server, mut pull) = pull(5);
        send(&server, answer(None, "a"));
        assert_eq!(at_hand(&mut pull), "a");
        advance(after).await;
        send(&server, answer(Some(status), ""));
        assert!(pull.next().now_or_never().expect("it waits").is_none());
        pull.ran_out()
    }

    #[tokio::test(start_paused = true)]
    async fn a_pull_closed_before_its_expiry_says_the_queue_ran_out() {
        let early = EXPIRES / 2;
        let expired = EXPIRES + Duration::from_millis(1);

        // The word of a server from 2.12.4 on, at whatever time it comes.
        assert!(closed(StatusCode::NOT_FOUND, early).await);
        // An older server says it with the status of an expiry, ahead of the expiry.
        assert!(closed(StatusCode::TIMEOUT, early).await);
        // At its expiry a pull is closed whatever is left.
        assert!(!closed(StatusCode::TIMEOUT, expired).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_pull_without_that_word_says_nothing_of_the_queue() {
        let (server, mut full) = pull(1);
        send(&server, answer(None, "a"));
        assert_eq!(at_hand(&mut full), "a");
        assert!(full.next().now_or_never().expect("it waits").is_none());
        assert!(!full.ran_out(), "served in full");

        let (server, mut empty) = pull(5);
        send(&server, answer(Some(StatusCode::NOT_FOUND), ""));
        assert!(empty.next().await.is_none());
        assert!(!empty.ran_out(), "it brought nothing");

        let (server, mut silent) = pull(5);
        send(&server, answer(None, "a"));
        assert_eq!(at_hand(&mut silent), "a");
        assert!(silent.next().await.is_none());
        assert!(!silent.ran_out(), "the server never closed it");
    }

    #[tokio::test]
    async fn any_other_status_ends_the_pull_with_its_number_and_description() {
        for status in [StatusCode::REQUEST_TERMINATED, StatusCode::PIN_ID_MISMATCH] {
            let (server, mut pull) = pull(5);
            send(&server, answer(Some(status), ""));

            let refused = pull
                .next()
                .now_or_never()
                .expect("it waits")
                .expect("the pull ended")
                .expect_err("the pull was not refused");
            assert_eq!(refused.status, status);
            assert_eq!(
                refused.to_string(),
                format!("error while processing messages from the stream: {status}, Some(\"why\")")
            );
            assert!(pull.next().now_or_never().expect("it waits").is_none());
        }
    }

    #[tokio::test]
    async fn a_closed_subscription_ends_the_pull() {
        let (server, mut pull) = pull(5);
        drop(server);

        assert!(pull.next().now_or_never().expect("it waits").is_none());
    }
}
