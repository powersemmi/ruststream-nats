//! What a refused publish or subscription carries: the client's own error type and kind, which is
//! what a service reads to tell a stale expectation from an outage. One body, run in process and
//! against a running server.

#![cfg(feature = "testing")]

use std::error::Error;
use std::time::Duration;

use async_nats::jetstream::context::{
    GetStreamError, GetStreamErrorKind, PublishError as StreamPublishError,
    PublishErrorKind as StreamPublishKind,
};
use async_nats::jetstream::stream::{Config as StreamConfig, ConsumerError, ConsumerErrorKind};
use async_nats::{
    ConnectError, ConnectErrorKind, PublishError as ClientPublishError,
    PublishErrorKind as ClientPublishKind, RequestError, RequestErrorKind, SubscribeError,
    SubscribeErrorKind,
};
use bytes::BytesMut;
use ruststream::runtime::PublishExt;
use ruststream::testing::InProcess;
use ruststream::{Broker, ConnectedBroker, FromFramework, HeaderMap, OutgoingMessage, Publisher};
use ruststream_nats::prelude::*;
use ruststream_nats::{
    ConnectedNatsBroker, JetStreamPublisher, NatsError, NatsPublish, NatsRequest,
};

use crate::live;
use crate::raw::{raw, refusal, request, store};

const STREAM: &str = "RS_REFUSALS";
const SUBJECT: &str = "refusals.entry";

/// One byte over the server's default `max_payload`.
const OVERSIZED: usize = 1024 * 1024 + 1;

/// The client's error under the crate's.
#[track_caller]
fn client_error<E: Error + 'static>(err: &NatsError) -> &E {
    err.source()
        .and_then(<dyn Error>::downcast_ref::<E>)
        .unwrap_or_else(|| panic!("not the client's error: {err:?}"))
}

#[allow(clippy::future_not_send)]
async fn refused_with_the_clients_kinds(broker: &ConnectedNatsBroker) {
    stream_refusals(broker).await;
    connection_refusals(broker).await;
    subscription_refusals(broker).await;
    a_refused_message_keeps_the_headers_a_setting_replaces(broker).await;
}

/// The message handed back is the one sent, the header a stated setting would replace included.
#[allow(clippy::future_not_send)]
async fn a_refused_message_keeps_the_headers_a_setting_replaces(broker: &ConnectedNatsBroker) {
    let publisher = broker.publisher(JetStreamPublish::default().expect_stream(STREAM));
    let options = JetStreamOptions {
        message_id: Some("entry-new".into()),
        ..JetStreamOptions::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Msg-Id", "entry-old");
    headers.insert("Nats-Expected-Stream", "ELSEWHERE");
    headers.insert("x-note", "line one\r\nline two");
    let msg = OutgoingMessage::produced(SUBJECT, BytesMut::from(&b"{}"[..]))
        .with_headers(headers.clone());

    let refused = publisher
        .send(msg, Some(&options), FromFramework::__VALUE)
        .await
        .expect_err("a newline has no NATS form");
    let back = refused
        .into_message()
        .expect("the client never took the message");
    assert_eq!(back.headers(), &headers);
}

#[allow(clippy::future_not_send)]
async fn stream_refusals(broker: &ConnectedNatsBroker) {
    let _consumer = broker
        .subscribe_with(JetStreamSubject::new(SUBJECT, STREAM))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(JetStreamPublish::default());
    store(
        &publisher,
        SUBJECT,
        b"1",
        JetStreamOptions {
            message_id: Some("entry-1".into()),
            ..JetStreamOptions::default()
        },
    )
    .await
    .expect("stored");

    for (options, expected) in [
        (
            JetStreamOptions {
                expect_last_sequence: Some(0),
                ..JetStreamOptions::default()
            },
            StreamPublishKind::WrongLastSequence,
        ),
        (
            JetStreamOptions {
                expect_last_subject_sequence: Some(7),
                ..JetStreamOptions::default()
            },
            StreamPublishKind::WrongLastSequence,
        ),
        (
            JetStreamOptions {
                expect_last_message_id: Some("entry-0".into()),
                ..JetStreamOptions::default()
            },
            StreamPublishKind::WrongLastMessageId,
        ),
    ] {
        let err = store(&publisher, SUBJECT, b"2", options)
            .await
            .expect_err("the stream moved on");
        let kind = client_error::<StreamPublishError>(refusal(&err)).kind();
        assert_eq!(kind, expected);
    }

    a_repeated_id_beside_an_expectation(&publisher).await;

    let elsewhere = broker.publisher(JetStreamPublish::default().expect_stream("SOMEWHERE_ELSE"));
    for (publisher, subject, expected) in [
        (&elsewhere, SUBJECT, StreamPublishKind::Other),
        (
            &publisher,
            "refusals-nobody.entry",
            StreamPublishKind::StreamNotFound,
        ),
        (&publisher, "refusals entry", StreamPublishKind::Other),
    ] {
        let err = store(publisher, subject, b"2", JetStreamOptions::default())
            .await
            .expect_err("no stream takes it");
        let kind = client_error::<StreamPublishError>(refusal(&err)).kind();
        assert_eq!(kind, expected, "{subject}");
    }
    let err = store(
        &publisher,
        SUBJECT,
        &vec![0; OVERSIZED],
        JetStreamOptions::default(),
    )
    .await
    .expect_err("over max_payload");
    let kind = client_error::<StreamPublishError>(refusal(&err)).kind();
    assert_eq!(kind, StreamPublishKind::MaxPayloadExceeded);
}

/// The stream checks the sequences before the duplicate window and the last message id after it,
/// and a message without an id leaves the stream without a last one.
async fn a_repeated_id_beside_an_expectation(publisher: &JetStreamPublisher) {
    let repeat = JetStreamOptions {
        message_id: Some("entry-1".into()),
        ..JetStreamOptions::default()
    };
    for stale in [
        JetStreamOptions {
            expect_last_sequence: Some(0),
            ..repeat.clone()
        },
        JetStreamOptions {
            expect_last_subject_sequence: Some(7),
            ..repeat.clone()
        },
    ] {
        let err = store(publisher, SUBJECT, b"1", stale)
            .await
            .expect_err("a repeat with a stale sequence is refused");
        let kind = client_error::<StreamPublishError>(refusal(&err)).kind();
        assert_eq!(kind, StreamPublishKind::WrongLastSequence);
    }
    let stored = store(
        publisher,
        SUBJECT,
        b"1",
        JetStreamOptions {
            expect_last_message_id: Some("entry-0".into()),
            ..repeat
        },
    )
    .await
    .expect("a repeat is acknowledged before the last message id is checked");
    assert!(stored.duplicate);

    store(publisher, SUBJECT, b"2", JetStreamOptions::default())
        .await
        .expect("stored");
    let err = store(
        publisher,
        SUBJECT,
        b"3",
        JetStreamOptions {
            expect_last_message_id: Some("entry-1".into()),
            ..JetStreamOptions::default()
        },
    )
    .await
    .expect_err("the last message carried no id");
    let kind = client_error::<StreamPublishError>(refusal(&err)).kind();
    assert_eq!(kind, StreamPublishKind::WrongLastMessageId);
}

/// What the client refuses on a plain publish and on a request.
#[allow(clippy::future_not_send, deprecated)]
async fn connection_refusals(broker: &ConnectedNatsBroker) {
    let publisher = broker.publisher(NatsPublish);
    let requester = broker.publisher(NatsRequest);
    let big = vec![0; OVERSIZED];
    for (subject, payload, publish_kind, request_kind) in [
        (
            "refusals nobody",
            &b"x"[..],
            ClientPublishKind::InvalidSubject,
            RequestErrorKind::InvalidSubject,
        ),
        (
            "refusals-nobody.big",
            &big[..],
            ClientPublishKind::MaxPayloadExceeded,
            RequestErrorKind::MaxPayloadExceeded,
        ),
    ] {
        let err = publisher
            .message(&raw(payload))
            .to(subject)
            .publish()
            .await
            .expect_err("the client refuses it");
        let kind = client_error::<ClientPublishError>(refusal(&err)).kind();
        assert_eq!(kind, publish_kind, "publish {subject}");

        let Err(err) = requester
            .message(&request(payload))
            .to(subject)
            .request()
            .response()
            .await
        else {
            panic!("the client refuses the request to {subject}");
        };
        let ruststream::runtime::RequestError::NotSent(err) = err else {
            panic!("the request was not sent: {err}");
        };
        let kind = client_error::<ClientPublishError>(refusal(&err)).kind();
        assert_eq!(kind, publish_kind, "request {subject}");

        let Err(err) = RequestReply::request(
            &publisher,
            OutgoingMessage::produced(subject, BytesMut::from(payload)),
            Duration::from_secs(1),
        )
        .await
        else {
            panic!("the client refuses the request to {subject}");
        };
        let kind = client_error::<RequestError>(&err).kind();
        assert_eq!(kind, request_kind, "request_reply {subject}");
    }
    let Err(err) = RequestReply::request(
        &publisher,
        OutgoingMessage::produced("refusals-nobody.asked", BytesMut::new()),
        Duration::from_secs(1),
    )
    .await
    else {
        panic!("nobody serves the subject");
    };
    let kind = client_error::<RequestError>(&err).kind();
    assert_eq!(kind, RequestErrorKind::NoResponders);
}

#[allow(clippy::future_not_send)]
async fn subscription_refusals(broker: &ConnectedNatsBroker) {
    for subject in ["orders..created", "orders created"] {
        let err = broker
            .subscribe_with(CoreWildcard::new(subject))
            .await
            .expect_err("not a subject");
        let kind = client_error::<SubscribeError>(&err).kind();
        assert_eq!(kind, SubscribeErrorKind::InvalidSubject, "{subject}");
    }
    let err = broker
        .subscribe_with(CoreSubject::new("orders").queue_group("two words"))
        .await
        .expect_err("a queue group is one token");
    let kind = client_error::<SubscribeError>(&err).kind();
    assert_eq!(kind, SubscribeErrorKind::InvalidQueueName);

    let err = broker
        .subscribe_with(JetStreamSubject::new(SUBJECT, "OR.DERS"))
        .await
        .expect_err("not a stream name");
    let kind = client_error::<GetStreamError>(&err).kind();
    assert_eq!(kind, GetStreamErrorKind::InvalidStreamName);

    let err = broker
        .subscribe_with(JetStreamSubject::new(SUBJECT, STREAM).durable("wor ker"))
        .await
        .expect_err("not a durable name");
    let kind = client_error::<ConsumerError>(&err).kind();
    assert_eq!(kind, ConsumerErrorKind::Request);
    // What the server answers carries a `JetStream` API error. The in-process server reports the
    // kind a service meets without one.
    let err = broker
        .subscribe_with(JetStreamSubject::new("refusals..entry", STREAM).durable("worker"))
        .await
        .expect_err("not a filter subject");
    let kind = client_error::<ConsumerError>(&err).kind();
    assert_eq!(kind, ConsumerErrorKind::Request);
}

/// An address the client does not parse is refused before anything is dialled, so both modes ask
/// with the same one.
const NO_ADDRESS: &str = "nats://[";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_process() {
    let broker = NatsBroker::new("nats://localhost:4222")
        .connect_in_process()
        .await
        .expect("connect in process");
    refused_with_the_clients_kinds(&broker).await;

    let err = NatsBroker::new(NO_ADDRESS)
        .connect_in_process()
        .await
        .expect_err("not an address");
    address_refusal(&err);
}

fn address_refusal(err: &NatsError) {
    let kind = client_error::<ConnectError>(err).kind();
    assert_eq!(kind, ConnectErrorKind::ServerParse);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live() {
    let Some(url) = live::url("NATS_TEST_URL") else {
        return;
    };
    let broker = NatsBroker::new(url.as_str())
        .connect()
        .await
        .expect("connect");
    let jetstream = broker.jetstream();
    let _ = jetstream.delete_stream(STREAM).await;
    jetstream
        .create_stream(StreamConfig {
            name: STREAM.to_owned(),
            subjects: vec![SUBJECT.to_owned()],
            ..StreamConfig::default()
        })
        .await
        .expect("create the stream");
    refused_with_the_clients_kinds(&broker).await;
    jetstream
        .delete_stream(STREAM)
        .await
        .expect("delete the stream");
    broker.shutdown().await.expect("shutdown");

    let err = NatsBroker::new(NO_ADDRESS)
        .connect()
        .await
        .expect_err("not an address");
    address_refusal(&err);
}
