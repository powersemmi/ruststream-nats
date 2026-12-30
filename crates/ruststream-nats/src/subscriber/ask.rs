//! The question a subscription puts to the server about its consumer, and what a batch
//! subscription does with the answer: whether the queue is empty, and, after a refused pull,
//! whether the consumer still serves the subscription.

use std::future::Future;
use std::mem::replace;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use async_nats::jetstream::consumer::{Info, PullConsumer};
use async_nats::jetstream::context::ConsumerInfoErrorKind;
use pin_project_lite::pin_project;
use thiserror::Error;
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
    /// The question was refused, or nothing came in time; the reason.
    Unanswered(String),
}

/// What a subscription keeps about its consumer from one batch stream to the next.
pub(super) struct Standing {
    /// Cleared once the usual question went unanswered.
    pub(super) may_ask: bool,
    /// Until when no refused pull is asked about, one such question having gone unanswered.
    quiet_until: Option<Instant>,
    warned: bool,
    /// Set once the subscription has reported why it ends.
    pub(super) ended: bool,
}

impl Standing {
    pub(super) const fn new() -> Self {
        Self {
            may_ask: true,
            quiet_until: None,
            warned: false,
            ended: false,
        }
    }
}

/// Reads `consumer` from the server, giving it `within` to answer.
pub(super) async fn ask(consumer: &PullConsumer, within: Duration) -> Answer {
    match timeout(within, consumer.get_info()).await {
        Ok(Ok(info)) => Answer::Info(Box::new(info)),
        Ok(Err(err))
            if matches!(
                err.kind(),
                ConsumerInfoErrorKind::NotFound | ConsumerInfoErrorKind::StreamNotFound
            ) =>
        {
            Answer::Gone
        }
        Ok(Err(err)) => Answer::Unanswered(err.to_string()),
        Err(_) => Answer::Unanswered("no answer in time".to_owned()),
    }
}

/// Why a subscription ends after a refused pull.
#[derive(Debug, Error)]
#[error("consumer `{consumer}` of stream `{stream}` {reason}")]
pub(super) struct Closed {
    stream: String,
    consumer: String,
    reason: Reason,
}

#[derive(Debug, Error)]
enum Reason {
    #[error("is gone: the consumer or its stream was deleted")]
    Gone,
    #[error("was deleted and made anew since this subscription opened it")]
    Remade,
    #[error(
        "no longer takes this subscription's pulls: max_batch is {limit}, and {asked} messages \
         were asked for"
    )]
    MaxBatch { limit: i64, asked: usize },
    #[error(
        "no longer takes this subscription's pulls: max_expires is {limit:?}, and the pull was to \
         wait {wait:?}"
    )]
    MaxExpires { limit: Duration, wait: Duration },
}

/// What `answer` about the consumer says of the pull the server refused, one for `asked` messages
/// that was to wait `wait`: why the subscription ends, or nothing when the refusal passes.
/// `opened` is the consumer as the subscription opened it.
pub(super) fn closes(
    opened: &Info,
    answer: &Answer,
    asked: usize,
    wait: Duration,
) -> Option<Closed> {
    let reason = match answer {
        Answer::Gone => Reason::Gone,
        Answer::Info(info) if info.created != opened.created => Reason::Remade,
        Answer::Info(info) => {
            // A limit of zero or less is no limit. The text of the refusal is not read: the
            // server words a limit, a restart and a change of leader with one status.
            let max_batch = info.config.max_batch;
            let max_expires = info.config.max_expires;
            if usize::try_from(max_batch).is_ok_and(|limit| limit > 0 && asked > limit) {
                Reason::MaxBatch {
                    limit: max_batch,
                    asked,
                }
            } else if !max_expires.is_zero() && wait > max_expires {
                Reason::MaxExpires {
                    limit: max_expires,
                    wait,
                }
            } else {
                return None;
            }
        }
        Answer::Unanswered(_) => return None,
    };
    Some(Closed {
        stream: opened.stream_name.clone(),
        consumer: opened.name.clone(),
        reason,
    })
}

/// A question about a refused pull: what the pull asked for, when the question was made and how
/// long after it none follows if nothing answers.
#[derive(Clone, Copy)]
struct Refusal {
    asked: usize,
    wait: Duration,
    made: Instant,
    every: Duration,
}

pin_project! {
    /// What a batch subscription asks about its consumer.
    ///
    /// Once it found nothing to take, it asks whether the queue is empty: at most one question is
    /// sent in a `pull_expires`, and none after one went unanswered. After a refused pull it asks
    /// whether the consumer still serves it: once per refusal, and, where nothing answers, at
    /// most once in a `pull_expires`.
    pub(super) struct Question<'a, Ask, Asking> {
        ask: Ask,
        #[pin]
        asking: Option<Asking>,
        // Lives in the subscription, so that a batch stream opened again stays silent.
        standing: &'a mut Standing,
        opened: &'a Info,
        // Set while the open question is about a refused pull.
        refusal: Option<Refusal>,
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
    pub(super) const fn new(ask: Ask, standing: &'a mut Standing, opened: &'a Info) -> Self {
        Self {
            ask,
            asking: None,
            standing,
            opened,
            refusal: None,
            asked: None,
            empty_at: None,
            seen: 0,
        }
    }

    /// Makes a question unless one was made within `every`, and says whether it did. It is sent by
    /// the first [`poll`](Self::poll).
    pub(super) fn put(self: Pin<&mut Self>, every: Duration) -> bool {
        let mut this = self.project();
        if !this.standing.may_ask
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

    /// Makes the question about a pull the server refused: the messages it asked for and how long
    /// it was to wait. A usual question still open was sent before the refusal, so it is dropped.
    pub(super) fn put_refused(
        self: Pin<&mut Self>,
        (asked, wait): (usize, Duration),
        every: Duration,
    ) {
        let mut this = self.project();
        let made = Instant::now();
        if this.standing.quiet_until.is_some_and(|until| made < until) {
            return;
        }
        *this.refusal = Some(Refusal {
            asked,
            wait,
            made,
            every,
        });
        this.asking.set(Some((this.ask)()));
    }

    /// Whether the answer about a refused pull is still to come.
    pub(super) const fn awaits_refusal(&self) -> bool {
        self.refusal.is_some()
    }

    /// Whether the subscription has reported why it ends.
    pub(super) const fn ended(&self) -> bool {
        self.standing.ended
    }

    /// Takes the answer of an open question if it has come, and returns why the subscription ends
    /// where the answer says so.
    pub(super) fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Closed> {
        let mut this = self.project();
        let asking = this.asking.as_mut().as_pin_mut()?;
        let Poll::Ready(answer) = asking.poll(cx) else {
            return None;
        };
        this.asking.set(None);
        let refusal = this.refusal.take();
        if let Answer::Unanswered(reason) = &answer {
            if !replace(&mut this.standing.warned, true) {
                warn_unanswered(this.opened, reason);
            }
            match refusal {
                Some(refusal) => {
                    this.standing.quiet_until = refusal.made.checked_add(refusal.every);
                }
                None => this.standing.may_ask = false,
            }
            return None;
        }
        if let Some(refusal) = refusal {
            let closed = closes(this.opened, &answer, refusal.asked, refusal.wait);
            this.standing.ended = closed.is_some();
            return closed;
        }
        if let Answer::Info(info) = answer {
            let reached = info.delivered.stream_sequence;
            *this.empty_at = (info.num_pending == 0 && reached >= *this.seen).then_some(reached);
        }
        None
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

fn warn_unanswered(consumer: &Info, reason: &str) {
    let (stream, consumer) = (consumer.stream_name.as_str(), consumer.name.as_str());
    warn!(
        target: "ruststream::nats",
        stream,
        consumer,
        error = reason,
        "cannot ask the server about the consumer: the question takes the right to publish to \
         `$JS.API.CONSUMER.INFO.{stream}.{consumer}`",
    );
}
