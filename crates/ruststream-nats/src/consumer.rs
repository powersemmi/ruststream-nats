//! How a `JetStream` subscription opens its consumer: one that is missing is created, and one that
//! exists keeps every setting the service does not name.

use std::num::NonZeroU32;
use std::time::Duration;

use async_nats::jetstream::consumer::{AckPolicy, Config, DeliverPolicy, PullConsumer, pull};
use async_nats::jetstream::response::Response;
use async_nats::jetstream::stream::{
    ConsumerCreateStrictError, ConsumerCreateStrictErrorKind, ConsumerError, ConsumerErrorKind,
    Stream,
};
use async_nats::jetstream::{Context, ErrorCode};
use serde_json::{Value, json};

use crate::error::NatsError;
use crate::subject::DEFAULT_PULL_EXPIRES;

/// The ack wait of a consumer this crate creates for a descriptor that names none.
pub(crate) const DEFAULT_ACK_WAIT: Duration = Duration::from_secs(30);
/// The in-flight cap of a consumer this crate creates for a descriptor that names none.
const DEFAULT_MAX_ACK_PENDING: i64 = 1024;

/// What a descriptor says about its consumer. A `None` setting is one the service did not name.
#[derive(Clone, Copy, Debug)]
pub struct NamedSettings<'a> {
    pub durable: Option<&'a str>,
    pub filter_subject: &'a str,
    pub ack_wait: Option<Duration>,
    pub max_ack_pending: Option<i64>,
    pub max_deliver: Option<NonZeroU32>,
    pub deliver_policy: Option<DeliverPolicy>,
}

impl NamedSettings<'_> {
    /// The consumer to create when the server has none.
    fn new_consumer(self) -> pull::Config {
        pull::Config {
            durable_name: self.durable.map(str::to_owned),
            filter_subject: self.filter_subject.to_owned(),
            ack_wait: self.ack_wait.unwrap_or(DEFAULT_ACK_WAIT),
            max_ack_pending: self.max_ack_pending.unwrap_or(DEFAULT_MAX_ACK_PENDING),
            deliver_policy: self.deliver_policy.unwrap_or(DeliverPolicy::All),
            // Zero is how the client writes no limit.
            max_deliver: self.max_deliver.map_or(0, |max| i64::from(max.get())),
            ..Default::default()
        }
    }
}

/// Whether the server accepts `name` for a stream or a durable consumer.
pub(crate) fn is_name(name: &str) -> bool {
    !name.is_empty()
        && !name
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '.' | '*' | '>' | '/' | '\\'))
}

/// Reports that a start moves an existing consumer to another filter.
pub(crate) fn warn_filter_moved(
    stream: &str,
    consumer: &str,
    server_filter: &[String],
    service_filter: &str,
) {
    tracing::warn!(
        stream,
        consumer,
        server_filter = server_filter.join(", "),
        service_filter,
        "the consumer's filter differs from the subscription's subject and is changed to it"
    );
}

/// Reports that a named ack wait does not act on a consumer whose `backoff` sets it.
fn warn_backoff_wins(stream: &str, consumer: &str, backoff_ack_wait: Duration, named: Duration) {
    tracing::warn!(
        stream,
        consumer,
        backoff_ack_wait = ?backoff_ack_wait,
        named_ack_wait = ?named,
        "the consumer's backoff sets its ack wait, so the named one is not written"
    );
}

/// Opens the pull consumer `named` describes on `stream`.
pub(crate) async fn open(
    context: &Context,
    stream: &Stream,
    stream_name: &str,
    named: NamedSettings<'_>,
) -> Result<PullConsumer, NatsError> {
    // A name the server refuses is left to the create request to refuse: a lookup of it is a
    // request nothing answers.
    let Some(name) = named.durable.filter(|name| is_name(name)) else {
        return stream
            .create_consumer(named.new_consumer())
            .await
            .map_err(|err| {
                let consumer = named.durable.map_or_else(
                    || "a consumer".to_owned(),
                    |name| format!("consumer `{name}`"),
                );
                refused(ConsumerError::with_source(
                    err.kind(),
                    format!("creating {consumer} of stream `{stream_name}`: {err}"),
                ))
            });
    };
    // The strict create goes first: it makes a missing consumer and accepts a matching one, so
    // only a consumer that differs takes the right to read it. A server before 2.10 does not know
    // the create from an update and would overwrite, so there the consumer is read first.
    let mut found = if context.client().is_server_compatible(2, 10, 0) {
        None
    } else {
        lookup(context, stream_name, name).await?
    };
    if found.is_none() {
        match stream.create_consumer_strict(named.new_consumer()).await {
            Ok(consumer) => return Ok(consumer),
            // The server answered, so the consumer may exist. It is not only "exists already":
            // the server holds the new consumer to the stream's limits before it compares.
            Err(err)
                if matches!(
                    err.kind(),
                    ConsumerCreateStrictErrorKind::AlreadyExists
                        | ConsumerCreateStrictErrorKind::JetStream(_)
                ) =>
            {
                let exists = err.kind() == ConsumerCreateStrictErrorKind::AlreadyExists;
                found = match lookup(context, stream_name, name).await {
                    Ok(Some(config)) => Some(config),
                    Err(unread) if exists => return Err(unread),
                    _ => {
                        return Err(refused_strict(
                            stream_name,
                            name,
                            named.filter_subject,
                            &err,
                        ));
                    }
                };
            }
            Err(err) => {
                return Err(refused_strict(
                    stream_name,
                    name,
                    named.filter_subject,
                    &err,
                ));
            }
        }
    }
    if let Some(existing) = found {
        keep(context, stream_name, name, existing, named).await?;
    }
    stream.get_consumer(name).await.map_err(|err| {
        refused(ConsumerError::with_source(
            ConsumerErrorKind::Request,
            format!("{}: {err}", reading(stream_name, name)),
        ))
    })
}

/// What a failed read of a consumer was doing, and the right it takes.
fn reading(stream: &str, name: &str) -> String {
    format!(
        "reading consumer `{name}` of stream `{stream}`, which takes the right to publish to \
         `$JS.API.CONSUMER.INFO.{stream}.{name}`"
    )
}

/// How long one pull of a batch from `consumer` waits. The server refuses a pull above the
/// consumer's `max_expires`, so the default gives way to it and a `named` value above it is an
/// error.
pub(crate) fn pull_expires(
    consumer: &PullConsumer,
    named: Option<Duration>,
) -> Result<Duration, NatsError> {
    let info = consumer.cached_info();
    let limit = info.config.max_expires;
    match named {
        _ if limit.is_zero() => Ok(named.unwrap_or(DEFAULT_PULL_EXPIRES)),
        None => Ok(DEFAULT_PULL_EXPIRES.min(limit)),
        Some(named) if named <= limit => Ok(named),
        Some(named) => Err(refused(ConsumerError::with_source(
            ConsumerErrorKind::Other,
            format!(
                "consumer `{}` of stream `{}` allows a pull to wait {limit:?} (max_expires), and \
                 the subscription names pull_expires {named:?}",
                info.name, info.stream_name
            ),
        ))),
    }
}

/// The configuration of the consumer `name` as the server words it, `None` when there is none.
///
/// It stays untyped so that writing it back loses nothing the client has no field for.
async fn lookup(context: &Context, stream: &str, name: &str) -> Result<Option<Value>, NatsError> {
    let response: Response<Value> = context
        .request(format!("CONSUMER.INFO.{stream}.{name}"), &json!({}))
        .await
        .map_err(|err| {
            refused(ConsumerError::with_source(
                ConsumerErrorKind::Request,
                format!("{}: {err}", reading(stream, name)),
            ))
        })?;
    match response {
        Response::Ok(mut info) => Ok(Some(info["config"].take())),
        Response::Err { error } if error.error_code() == ErrorCode::CONSUMER_NOT_FOUND => Ok(None),
        Response::Err { error } => Err(refused(ConsumerError::with_source(
            ConsumerErrorKind::JetStream(error),
            format!("reading consumer `{name}` of stream `{stream}`"),
        ))),
    }
}

/// Puts the settings the descriptor names into an existing consumer, and writes it only when that
/// changes something.
async fn keep(
    context: &Context,
    stream: &str,
    name: &str,
    mut config: Value,
    named: NamedSettings<'_>,
) -> Result<(), NatsError> {
    let current: Config =
        serde_json::from_value(config.clone()).map_err(|err| unreadable(stream, name, &err))?;
    // Every delivery is acknowledged on its own: another kind of consumer would lose requeued
    // messages in silence.
    if current.deliver_subject.is_some() || current.ack_policy != AckPolicy::Explicit {
        return Err(refused(ConsumerError::with_source(
            ConsumerErrorKind::InvalidConsumerType,
            format!(
                "consumer `{name}` of stream `{stream}` is not a pull consumer with explicit \
                 acknowledgement"
            ),
        )));
    }
    let Some(fields) = config.as_object_mut() else {
        return Ok(());
    };

    // A consumer may have a name and not be durable. The server discards such a one once it was
    // idle for its threshold, and the position the service asks to keep goes with it.
    let discarded = current.durable_name.is_none();
    let mut changed = discarded;
    if discarded {
        fields.insert("durable_name".to_owned(), name.into());
    }
    let filters = if current.filter_subjects.is_empty() {
        vec![current.filter_subject]
    } else {
        current.filter_subjects
    };
    let moved = filters != [named.filter_subject];
    if moved {
        fields.remove("filter_subjects");
        fields.insert("filter_subject".to_owned(), named.filter_subject.into());
        changed = true;
    }
    if let Some(ack_wait) = named.ack_wait.filter(|wait| *wait != current.ack_wait) {
        // The server takes the ack wait of a consumer with a `backoff` from its first step, so a
        // write would change nothing and be made again at every start.
        if current.backoff.is_empty() {
            let nanos = u64::try_from(ack_wait.as_nanos()).unwrap_or(u64::MAX);
            fields.insert("ack_wait".to_owned(), nanos.into());
            changed = true;
        } else {
            warn_backoff_wins(stream, name, current.ack_wait, ack_wait);
        }
    }
    if let Some(max) = named
        .max_ack_pending
        .filter(|max| *max != current.max_ack_pending)
    {
        fields.insert("max_ack_pending".to_owned(), max.into());
        changed = true;
    }
    if let Some(max) = named
        .max_deliver
        .map(|max| i64::from(max.get()))
        .filter(|max| *max != current.max_deliver)
    {
        fields.insert("max_deliver".to_owned(), max.into());
        changed = true;
    }
    if let Some(policy) = named
        .deliver_policy
        .filter(|policy| *policy != current.deliver_policy)
    {
        fields.remove("opt_start_seq");
        fields.remove("opt_start_time");
        if let Value::Object(policy) =
            serde_json::to_value(policy).map_err(|err| unreadable(stream, name, &err))?
        {
            fields.extend(policy);
        }
        changed = true;
    }
    if !changed {
        return Ok(());
    }
    if moved {
        warn_filter_moved(stream, name, &filters, named.filter_subject);
    }

    write(context, stream, name, &config).await?;
    if discarded {
        // Apart from the write above: the server sets the timer that discards the consumer by what
        // the consumer was before a write, so one that made it durable and dropped the threshold
        // at once would leave the timer running.
        if let Some(fields) = config.as_object_mut() {
            fields.remove("inactive_threshold");
        }
        write(context, stream, name, &config).await?;
    }
    Ok(())
}

/// Writes the configuration of the existing consumer `name`.
async fn write(
    context: &Context,
    stream: &str,
    name: &str,
    config: &Value,
) -> Result<(), NatsError> {
    // The subject the client itself writes to, so a permission that lets it create the consumer
    // lets it change it too.
    let subject = match config["filter_subject"].as_str() {
        Some(filter) if !filter.is_empty() => {
            format!("CONSUMER.CREATE.{stream}.{name}.{filter}")
        }
        _ => format!("CONSUMER.CREATE.{stream}.{name}"),
    };
    let changing = format!("changing consumer `{name}` of stream `{stream}`");
    let right = format!("which takes the right to publish to `$JS.API.{subject}`");
    let request = json!({ "stream_name": stream, "config": config, "action": "update" });
    let response: Response<Value> = context.request(subject, &request).await.map_err(|err| {
        refused(ConsumerError::with_source(
            ConsumerErrorKind::Request,
            format!("{changing}, {right}: {err}"),
        ))
    })?;
    match response {
        Response::Ok(_) => Ok(()),
        Response::Err { error } => Err(refused(ConsumerError::with_source(
            ConsumerErrorKind::JetStream(error),
            changing,
        ))),
    }
}

fn refused(err: ConsumerError) -> NatsError {
    NatsError::JetStream(Box::new(err))
}

/// The error of a strict create as the plain create words it, so a refusal reads the same whether
/// the consumer is durable or not.
fn refused_strict(
    stream: &str,
    name: &str,
    filter: &str,
    err: &ConsumerCreateStrictError,
) -> NatsError {
    let kind = match err.kind() {
        ConsumerCreateStrictErrorKind::TimedOut => ConsumerErrorKind::TimedOut,
        ConsumerCreateStrictErrorKind::Request => ConsumerErrorKind::Request,
        ConsumerCreateStrictErrorKind::InvalidConsumerType => {
            ConsumerErrorKind::InvalidConsumerType
        }
        ConsumerCreateStrictErrorKind::InvalidName => ConsumerErrorKind::InvalidName,
        ConsumerCreateStrictErrorKind::JetStream(error) => ConsumerErrorKind::JetStream(error),
        _ => ConsumerErrorKind::Other,
    };
    // A server that denies the publish answers nothing.
    let right = if matches!(
        kind,
        ConsumerErrorKind::TimedOut | ConsumerErrorKind::Request
    ) {
        format!(
            ", which takes the right to publish to \
             `$JS.API.CONSUMER.CREATE.{stream}.{name}.{filter}`"
        )
    } else {
        String::new()
    };
    refused(ConsumerError::with_source(
        kind,
        format!("creating consumer `{name}` of stream `{stream}`{right}: {err}"),
    ))
}

fn unreadable(stream: &str, name: &str, err: &serde_json::Error) -> NatsError {
    refused(ConsumerError::with_source(
        ConsumerErrorKind::Other,
        format!("the settings of consumer `{name}` of stream `{stream}`: {err}"),
    ))
}
