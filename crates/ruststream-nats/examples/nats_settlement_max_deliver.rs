//! How many times the server delivers a message: `max_deliver` on the descriptor. A retry of the
//! last delivery goes to the dead letter the mount site declares.
//!
//! ```text
//! cargo test --example nats_settlement_max_deliver --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! NATS_TEST_URL=nats://127.0.0.1:4222 RUSTSTREAM_REQUIRE_LIVE=1 \
//!     cargo test --example nats_settlement_max_deliver --features testing
//! nats() { docker run --rm --network container:ruststream-nats natsio/nats-box nats "$@"; }
//! nats stream add WAREHOUSE --subjects 'warehouse.orders' --defaults
//! nats stream add WAREHOUSE_DEAD --subjects 'warehouse.dead' --defaults
//! cargo run --example nats_settlement_max_deliver --features testing,ruststream/logging -- run
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "../tests/live/mod.rs"]
mod live;

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
}

// A stand-in for the warehouse, which has no stock for order 1.
async fn reserve_stock(order: &Order) -> Result<(), &'static str> {
    tokio::task::yield_now().await;
    if order.id == 1 {
        return Err("out of stock");
    }
    Ok(())
}

// --8<-- [start:service]
#[subscriber(
    JetStreamSubject::new("warehouse.orders", "WAREHOUSE")
        .durable("warehouse")
        .max_deliver(nonzero!(5u32))
)]
async fn reserve(order: &Order) -> HandlerOutcome {
    match reserve_stock(order).await {
        Ok(()) => HandlerOutcome::ack(),
        Err(reason) => {
            tracing::warn!(order.id, reason, "stock not reserved");
            HandlerOutcome::retry()
        }
    }
}

/// An order the warehouse gave up on. A stream stores the subject, so the dead letter waits here.
#[subscriber(JetStreamSubject::new("warehouse.dead", "WAREHOUSE_DEAD").durable("review"))]
async fn review(order: &Order) -> HandlerOutcome {
    tracing::error!(order.id, "order needs a person to look at it");
    HandlerOutcome::ack()
}

/// The service on the server at `url`.
fn app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("warehouse", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.include(reserve)
            .dead_letter("warehouse.dead")
            .include(review)
    })
}
// --8<-- [end:service]

#[ruststream::app]
fn service() -> impl App<State = ()> {
    app("nats://localhost:4222")
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::Duration;

    use async_nats::jetstream::Context;
    use async_nats::jetstream::stream::Config as StreamConfig;
    use ruststream::testing::TestApp;
    use ruststream::{Broker, ConnectedBroker};
    use ruststream_nats::prelude::*;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::{Order, app, live};

    /// How long the dead letter is given to arrive.
    const PATIENCE: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn the_fifth_delivery_is_dead_lettered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app("nats://localhost:4222")).await?;
        tb.broker::<NatsBroker>()
            .message(&Order { id: 1 })
            .to("warehouse.orders")
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .subscriber("warehouse.orders")
            .assert_called(5);
        tb.broker::<NatsBroker>()
            .subscriber("warehouse.dead")
            .assert_called_once()
            .with(&Order { id: 1 })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    const STREAMS: [(&str, &str); 2] = [
        ("WAREHOUSE", "warehouse.orders"),
        ("WAREHOUSE_DEAD", "warehouse.dead"),
    ];

    /// Creates the streams the service expects, replacing what an interrupted run left.
    async fn create_streams(jetstream: &Context) -> Result<(), Box<dyn Error>> {
        for (name, subject) in STREAMS {
            let _ = jetstream.delete_stream(name).await;
            jetstream
                .create_stream(StreamConfig {
                    name: name.to_owned(),
                    subjects: vec![subject.to_owned()],
                    ..StreamConfig::default()
                })
                .await?;
        }
        Ok(())
    }

    // --8<-- [start:live]
    /// A live `TestApp` does not wait for a dead letter the crate sends, so the test waits for
    /// the handler of the dead subject.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_order_is_dead_lettered_on_a_server() -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url("NATS_TEST_URL") else {
            return Ok(());
        };
        let admin = NatsBroker::new(url.as_str()).connect().await?;
        create_streams(&admin.jetstream()).await?;

        let outcome = async {
            let tb = TestApp::start_live(app(&url)).await?;
            let (called, mut calls) = mpsc::unbounded_channel();
            tb.broker::<NatsBroker>()
                .subscriber("warehouse.dead")
                .on_call(async move |_| {
                    let _ = called.send(());
                });

            tb.broker::<NatsBroker>()
                .message(&Order { id: 1 })
                .to("warehouse.orders")
                .publish()
                .await?;
            timeout(PATIENCE, calls.recv()).await?.expect("handled");

            tb.broker::<NatsBroker>()
                .subscriber("warehouse.dead")
                .assert_called_once()
                .with(&Order { id: 1 });
            tb.shutdown().await?;
            Ok::<_, Box<dyn Error>>(())
        }
        .await;

        for (name, _) in STREAMS {
            admin.jetstream().delete_stream(name).await?;
        }
        admin.shutdown().await?;
        outcome
    }
    // --8<-- [end:live]
}
