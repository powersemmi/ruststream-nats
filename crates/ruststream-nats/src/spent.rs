//! What happens to a `JetStream` delivery its consumer will not repeat.
//!
//! The consumer stops at `max_deliver` and `JetStream` has no dead letter of its own, so the crate
//! publishes one itself: the letter first, the original's acknowledgement once the stream has
//! confirmed it.

use std::sync::Arc;
use std::time::Duration;

use async_nats::HeaderMap as WireHeaders;
use async_nats::jetstream::consumer::Config;
use async_nats::jetstream::{self, AckKind};
use bytes::Bytes;
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::{AckError, HeaderMap, RetryDeclaration, Str};
use tokio::sync::Semaphore;
use tokio::time::{MissedTickBehavior, interval, timeout};
use tracing::{error, warn};

use crate::broker::{NatsConnection, STOP_BOUND};
use crate::convert::headers_to_nats;
#[cfg(feature = "testing")]
use crate::in_process::{Bus, JetStreamDelivery, Origin, PublishMode};

/// How many dead letters of one subscription are published and unconfirmed at a time.
const LETTERS_IN_FLIGHT: usize = 256;

/// How long the server is given to say which stream stores the dead letter's subject.
const LOOKUP_BOUND: Duration = Duration::from_secs(3);

/// What a subscription knows about the end of a delivery, shared by its deliveries. A subscription
/// with no limit and no dead letter has none.
#[derive(Debug)]
pub(crate) struct Rule {
    subscription: Box<str>,
    /// The registration's `max_attempts`, counted when the handler answers.
    max_attempts: Option<u64>,
    /// The consumer's `max_deliver`, after which the server delivers no more.
    server_limit: Option<u64>,
    letter: Option<Letter>,
}

/// The dead letter a registration declares.
#[derive(Debug)]
pub(crate) struct Letter {
    destination: Box<str>,
    post: Post,
}

/// How a dead letter leaves.
#[derive(Debug)]
enum Post {
    Server(Box<Server>),
    #[cfg(feature = "testing")]
    InProcess(Arc<Bus>),
}

#[derive(Debug)]
struct Server {
    context: jetstream::Context,
    connection: Arc<NatsConnection>,
    /// Whether a stream stores the dead subject, so there is a confirmation to wait for.
    stored: bool,
    room: Semaphore,
    /// How often the original's deadline is pushed back while its letter is under way.
    progress: Duration,
    /// How long one publish is given, its confirmation included: the connection's request
    /// timeout. The `JetStream` context also gives up on a confirmation after its own 5 s, so a
    /// longer request timeout does not lengthen that wait.
    patience: Duration,
}

/// What a retry of one delivery comes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// The delivery has retries left.
    Retry,
    /// The delivery goes to the declared dead letter.
    Letter,
    /// `max_attempts` is spent and there is no dead letter.
    Term,
    /// The server delivers it no more and there is no dead letter.
    Refuse,
}

impl Letter {
    /// The letter of a subscription on a server, whose consumer is configured as `consumer`.
    ///
    /// Asks which stream stores `destination`. A missing stream, a missing right and a server that
    /// does not answer all leave a plain publish, and never fail the start.
    pub(crate) async fn open(
        context: &jetstream::Context,
        connection: Arc<NatsConnection>,
        destination: &str,
        consumer: &Config,
    ) -> Self {
        let looked_up = timeout(
            LOOKUP_BOUND,
            context.stream_by_subject(destination.to_owned()),
        )
        .await;
        let reason = match looked_up {
            Ok(Ok(_)) => None,
            Ok(Err(err)) => Some(err.to_string()),
            Err(elapsed) => Some(elapsed.to_string()),
        };
        if let Some(reason) = &reason {
            warn!(
                target: "ruststream::nats",
                dead_letter = destination,
                %reason,
                "no stream stores the dead-letter subject as far as the server says, so dead \
                 letters are published without a confirmation",
            );
        }
        // A consumer with a `backoff` gives each delivery the step of its number to answer in.
        let ack_wait = consumer
            .backoff
            .iter()
            .copied()
            .fold(consumer.ack_wait, Duration::min);
        let client = context.client();
        Self {
            destination: destination.into(),
            post: Post::Server(Box::new(Server {
                context: context.clone(),
                connection,
                stored: reason.is_none(),
                room: Semaphore::new(LETTERS_IN_FLIGHT),
                progress: (ack_wait / 3).max(Duration::from_millis(10)),
                patience: client.timeout().unwrap_or(STOP_BOUND),
            })),
        }
    }

    /// The letter of a subscription on the in-process transport.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(bus: Arc<Bus>, destination: &str) -> Self {
        Self {
            destination: destination.into(),
            post: Post::InProcess(bus),
        }
    }
}

impl Rule {
    /// The rule of the subscription `subscription` on the consumer `consumer`, whose
    /// `max_deliver` is `max_deliver`. `None` where nothing bounds a delivery and no dead letter
    /// is declared.
    pub(crate) fn new(
        subscription: &str,
        consumer: &str,
        declared: &RetryDeclaration,
        max_deliver: i64,
        letter: Option<Letter>,
    ) -> Option<Arc<Self>> {
        // Below one is how the server writes "no limit".
        let server_limit = u64::try_from(max_deliver).ok().filter(|limit| *limit > 0);
        let max_attempts = declared.max_attempts().map(|cap| u64::from(cap.get()));
        if server_limit.is_none() && max_attempts.is_none() && letter.is_none() {
            return None;
        }
        let rule = Self {
            subscription: subscription.into(),
            max_attempts,
            server_limit,
            letter,
        };
        // Why not a refusal: the declaration has a meaning without a limit, a dead letter on the
        // first `retry()`. An administrator may also lift the limit of a running consumer, and
        // the service has to start on it.
        if rule.takes_first_retry()
            && let Some(letter) = &rule.letter
        {
            warn!(
                target: "ruststream::nats",
                subscription,
                consumer,
                dead_letter = %letter.destination,
                "a dead letter is declared and nothing bounds the deliveries, so retry() sends \
                 the message to it at once and a delayed retry never ends; name max_deliver on \
                 the subscription or the consumer, or max_attempts, to bound it",
            );
        }
        Some(Arc::new(rule))
    }

    /// Whether a dead letter is declared and neither the registration nor the server bounds the
    /// deliveries. A retry at once would then come back for ever, so it takes the dead letter.
    pub(crate) fn takes_first_retry(&self) -> bool {
        self.letter.is_some() && self.max_attempts.is_none() && self.server_limit.is_none()
    }

    /// What a retry of the delivery numbered `delivered` comes to.
    pub(crate) fn verdict(&self, delivered: u64) -> Verdict {
        let capped = self.max_attempts.is_some_and(|cap| delivered >= cap);
        if !capped && !self.is_last(delivered) {
            Verdict::Retry
        } else if self.letter.is_some() {
            Verdict::Letter
        } else if capped {
            Verdict::Term
        } else {
            Verdict::Refuse
        }
    }

    /// Whether the server delivers the message numbered `delivered` no more.
    fn is_last(&self, delivered: u64) -> bool {
        self.server_limit.is_some_and(|limit| delivered >= limit)
    }

    /// Says once per spent delivery where it goes, in the runtime's words.
    pub(crate) fn warn_spent(&self, delivered: u64) {
        if let Some(letter) = &self.letter {
            warn!(
                target: "ruststream::nats",
                subscription = %self.subscription,
                attempt = delivered,
                dead_letter = %letter.destination,
                "retry attempts exhausted; publishing the delivery to the dead-letter destination",
            );
        } else {
            warn!(
                target: "ruststream::nats",
                subscription = %self.subscription,
                attempt = delivered,
                "retry attempts exhausted and no dead-letter destination is declared; rejecting \
                 the delivery",
            );
        }
    }

    /// Reports a letter that did not get through: the original is left unacknowledged.
    fn report_unsent(&self, stream: &str, sequence: u64, delivered: u64, reason: &str) {
        let destination = self
            .letter
            .as_ref()
            .map_or("", |letter| &letter.destination);
        if self.is_last(delivered) {
            error!(
                target: "ruststream::nats",
                subscription = %self.subscription,
                stream,
                sequence,
                dead_letter = destination,
                error = reason,
                "the dead letter was not confirmed and the server delivers the message no more; \
                 fetch it from the stream by its sequence",
            );
        } else {
            warn!(
                target: "ruststream::nats",
                subscription = %self.subscription,
                stream,
                sequence,
                dead_letter = destination,
                error = reason,
                "the dead letter was not confirmed; the message is left unacknowledged and it \
                 comes back after the ack wait",
            );
        }
    }

    /// Sends the dead letter of `original` in a task of its own and returns.
    ///
    /// # Errors
    ///
    /// [`AckError`] once the connection has shut down, and for headers with no NATS form. The
    /// original stays unacknowledged.
    pub(crate) fn send(
        self: Arc<Self>,
        original: jetstream::Message,
        headers: Option<&HeaderMap>,
    ) -> Result<(), AckError> {
        let Some(Letter {
            post: Post::Server(server),
            ..
        }) = &self.letter
        else {
            return Err(AckError::Broker("this delivery has no dead letter".into()));
        };
        let Some(place) = server.connection.admit_letter() else {
            return Err(AckError::Broker(
                "the connection is closed, so the dead letter cannot be sent".into(),
            ));
        };
        // From the framework's headers, which are lower case. The wire's own would carry the
        // names the server acts on, and the stream would drop the letter as a duplicate of its
        // original while confirming it.
        let headers = headers_to_nats(&counted(headers), |_| false)
            .map_err(|err| AckError::Broker(Box::new(err)))?
            .unwrap_or_default();
        let connection = Arc::clone(&server.connection);
        connection.spawn_letter(place, self.deliver(original, headers));
        Ok(())
    }

    /// Publishes the letter and acknowledges the original, keeping the original's deadline away
    /// from the start to the confirmation.
    async fn deliver(self: Arc<Self>, original: jetstream::Message, headers: WireHeaders) {
        let Some(Letter {
            destination,
            post: Post::Server(server),
        }) = &self.letter
        else {
            return;
        };
        let mut due = interval(server.progress);
        due.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let payload = original.message.payload.clone();
        let sending = server.publish(destination, headers, payload);
        tokio::pin!(sending);
        let sent = loop {
            tokio::select! {
                biased;
                sent = &mut sending => break sent,
                _ = due.tick() => {
                    if let Err(err) = original.ack_with(AckKind::Progress).await {
                        warn!(
                            target: "ruststream::nats",
                            subscription = %self.subscription,
                            error = %err,
                            "the deadline of a message being dead-lettered was not extended",
                        );
                    }
                }
            }
        };
        match sent {
            Ok(()) => {
                if let Err(err) = original.ack().await {
                    warn!(
                        target: "ruststream::nats",
                        subscription = %self.subscription,
                        error = %err,
                        "the dead-lettered original was not acknowledged, so it may come back",
                    );
                }
            }
            Err(reason) => {
                let (stream, sequence, delivered) = original.info().map_or_else(
                    |_| (String::new(), 0, 0),
                    |info| {
                        (
                            info.stream.to_owned(),
                            info.stream_sequence,
                            info.delivered.unsigned_abs(),
                        )
                    },
                );
                self.report_unsent(&stream, sequence, delivered, &reason);
            }
        }
    }

    /// Publishes the letter of the in-process delivery `original` at once, then acknowledges it.
    ///
    /// # Errors
    ///
    /// [`AckError`] once the connection has shut down.
    #[cfg(feature = "testing")]
    pub(crate) fn send_in_process(
        &self,
        original: JetStreamDelivery,
        headers: Option<&HeaderMap>,
    ) -> Result<(), AckError> {
        let Some(Letter {
            destination,
            post: Post::InProcess(bus),
        }) = &self.letter
        else {
            return Err(AckError::Broker("this delivery has no dead letter".into()));
        };
        let published = bus.publish(
            destination,
            original.message.payload.clone(),
            &counted(headers),
            None,
            PublishMode::Core,
            Origin::Connection,
        );
        match published {
            Ok(_) => original.ack(),
            Err(err) if bus.is_closed() => Err(AckError::Broker(Box::new(err))),
            Err(err) => {
                self.report_unsent(
                    &original.info.stream,
                    original.info.stream_sequence,
                    original.info.delivered,
                    &err.to_string(),
                );
                // Dropped unsettled, so the consumer redelivers it after its ack wait.
                drop(original);
                Ok(())
            }
        }
    }
}

impl Server {
    async fn publish(
        &self,
        destination: &str,
        headers: WireHeaders,
        payload: Bytes,
    ) -> Result<(), String> {
        let _room = self.room.acquire().await.map_err(|err| err.to_string())?;
        let subject = destination.to_owned();
        let published = async {
            if self.stored {
                self.context
                    .publish_with_headers(subject, headers, payload)
                    .await
                    .map_err(|err| err.to_string())?
                    .await
                    .map_err(|err| err.to_string())?;
            } else {
                self.context
                    .client()
                    .publish_with_headers(subject, headers, payload)
                    .await
                    .map_err(|err| err.to_string())?;
            }
            Ok(())
        };
        timeout(self.patience, published)
            .await
            .map_err(|elapsed| elapsed.to_string())?
    }
}

/// The headers of the letter: the ones the handler saw, with one more retry counted.
fn counted(headers: Option<&HeaderMap>) -> HeaderMap {
    let mut headers = headers.cloned().unwrap_or_default();
    let count = headers
        .get_str(RETRY_COUNT_HEADER)
        .and_then(|count| count.parse::<u64>().ok())
        .unwrap_or(0);
    headers.insert(
        Str::from_static(RETRY_COUNT_HEADER),
        count.saturating_add(1).to_string(),
    );
    headers
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use ruststream::nonzero;

    use super::*;

    fn rule(max_attempts: Option<u32>, max_deliver: i64) -> Option<Arc<Rule>> {
        let mut declared = RetryDeclaration::new();
        if let Some(cap) = max_attempts.and_then(NonZeroU32::new) {
            declared = declared.with_max_attempts(cap);
        }
        Rule::new("orders", "svc", &declared, max_deliver, None)
    }

    #[test]
    fn a_subscription_with_nothing_to_bound_it_has_no_rule() {
        for unlimited in [-1, 0] {
            assert!(rule(None, unlimited).is_none());
        }
        assert!(
            Rule::new(
                "orders",
                "svc",
                &RetryDeclaration::new().with_max_attempts(nonzero!(1u32)),
                -1,
                None
            )
            .is_some()
        );
    }

    #[test]
    fn the_smaller_limit_spends_a_delivery() {
        let capped = rule(Some(2), 5).expect("a rule");
        assert_eq!(capped.verdict(1), Verdict::Retry);
        assert_eq!(capped.verdict(2), Verdict::Term);
        let limited = rule(Some(5), 2).expect("a rule");
        assert_eq!(limited.verdict(1), Verdict::Retry);
        assert_eq!(limited.verdict(2), Verdict::Refuse);
        let both = rule(Some(3), 3).expect("a rule");
        assert_eq!(both.verdict(3), Verdict::Term);
        assert_eq!(rule(None, 3).expect("a rule").verdict(3), Verdict::Refuse);
    }

    #[test]
    fn a_letter_counts_one_retry_more() {
        let mut headers = HeaderMap::new();
        headers.insert(Str::from_static(RETRY_COUNT_HEADER), "2".to_owned());
        assert_eq!(
            counted(Some(&headers)).get_str(RETRY_COUNT_HEADER),
            Some("3")
        );
        assert_eq!(counted(None).get_str(RETRY_COUNT_HEADER), Some("1"));
    }
}
