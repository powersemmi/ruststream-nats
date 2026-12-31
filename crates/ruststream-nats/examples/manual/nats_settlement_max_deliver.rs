//! The service of `examples/nats_settlement_max_deliver.rs` written without `#[subscriber]`: the
//! descriptor that names the limit is built in a function and passed to `subscriber`.
//!
//! ```text
//! cargo test --example manual_nats_settlement_max_deliver --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! NATS_TEST_URL=nats://127.0.0.1:4222 RUSTSTREAM_REQUIRE_LIVE=1 \
//!     cargo test --example manual_nats_settlement_max_deliver --features testing
//! nats() { docker run --rm --network container:ruststream-nats natsio/nats-box nats "$@"; }
//! nats stream add WAREHOUSE --subjects 'warehouse.orders' --defaults
//! nats stream add WAREHOUSE_DEAD --subjects 'warehouse.dead' --defaults
//! cargo run --example manual_nats_settlement_max_deliver --features testing,ruststream/logging -- run
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::future::{Future, ready};
use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "../../tests/live/mod.rs"]
mod live;

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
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
fn orders() -> JetStreamSubject {
    JetStreamSubject::new("warehouse.orders", "WAREHOUSE")
        .durable("warehouse")
        .max_deliver(nonzero!(5u32))
}

struct Reserve;

impl Handle<Order> for Reserve {
    async fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        match reserve_stock(order).await {
            Ok(()) => Ok(()),
            Err(reason) => {
                tracing::warn!(order.id, reason, "stock not reserved");
                Err(HandlerOutcome::retry())
            }
        }
    }
}

/// Where an order the warehouse gave up on waits: a stream stores the subject.
fn dead_orders() -> JetStreamSubject {
    JetStreamSubject::new("warehouse.dead", "WAREHOUSE_DEAD").durable("review")
}

struct Review;

impl Handle<Order> for Review {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::error!(order.id, "order needs a person to look at it");
        ready(Ok(()))
    }
}

/// The service on the server at `url`.
fn app(url: &str) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("warehouse", "0.1.0")).with_broker(NatsBroker::new(url), |b| {
        b.include(subscriber(orders(), Reserve).build())
            .dead_letter("warehouse.dead")
            .include(subscriber(dead_orders(), Review).build())
    })
}
// --8<-- [end:service]

fn main() -> ExitCode {
    run_main(|| app("nats://localhost:4222"))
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
