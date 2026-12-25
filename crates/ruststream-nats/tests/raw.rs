//! Messages that are bytes, for the tests whose subject is the transport under the codec.

use std::sync::{Arc, OnceLock};

use ruststream::runtime::{PublishError, PublishExt};
use ruststream::{HeaderMap, Outgoing, Serialized};
use ruststream_nats::{
    JetStreamOptions, JetStreamPublishSteps, JetStreamPublisher, NatsError, PublishAck,
};

/// Bytes that travel as they are, to the subject the call names.
#[derive(Debug, Outgoing, Serialized)]
pub(crate) struct Raw(Vec<u8>);

pub(crate) fn raw(bytes: impl AsRef<[u8]>) -> Raw {
    Raw(bytes.as_ref().to_vec())
}

/// Publishes `payload` into a stream and returns the stream's answer.
pub(crate) async fn store(
    publisher: &JetStreamPublisher,
    subject: &str,
    payload: &[u8],
    options: JetStreamOptions,
) -> Result<PublishAck, PublishError<NatsError>> {
    store_with(publisher, subject, payload, HeaderMap::new(), options).await
}

/// [`store`], with headers of the application's own.
pub(crate) async fn store_with(
    publisher: &JetStreamPublisher,
    subject: &str,
    payload: &[u8],
    headers: HeaderMap,
    options: JetStreamOptions,
) -> Result<PublishAck, PublishError<NatsError>> {
    let stored = Arc::new(OnceLock::new());
    let answer = Arc::clone(&stored);
    let payload = raw(payload);
    let mut message = publisher
        .message(&payload)
        .to(subject)
        .with_headers(headers);
    *message.options_mut() = Some(options);
    message
        .status(move |status| {
            answer
                .set(status.clone())
                .expect("one answer to one publish");
        })
        .publish()
        .await?;
    Ok(stored
        .get()
        .expect("an accepted publish reports its answer")
        .clone())
}

/// What the broker said about a publish it refused.
pub(crate) fn refusal<E: std::error::Error + 'static>(err: &PublishError<E>) -> &E {
    match err {
        PublishError::Publish { source, .. } => source,
        other => panic!("the publish failed before the broker saw it: {other}"),
    }
}
