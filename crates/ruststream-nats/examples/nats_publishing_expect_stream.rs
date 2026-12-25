//! A `JetStream` publisher that names its stream: `expect_stream` makes the server refuse a
//! publish whose subject that stream does not store.
//!
//! ```text
//! cargo test --example nats_publishing_expect_stream --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! nats() { docker run --rm --network container:ruststream-nats natsio/nats-box nats "$@"; }
//! nats stream add ORDERS --subjects 'orders.paid' --defaults
//! nats stream add SHIPMENTS --subjects 'shipments.*' --defaults
//! nats stream add DEAD --subjects 'dead.*' --defaults
//! cargo run --example nats_publishing_expect_stream --features testing,ruststream/logging -- run
//! ```

use std::time::Duration;

use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.paid")]
struct Order {
    id: u64,
    region: String,
}

/// A shipment, published to the subject of its region.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Shipment {
    order_id: u64,
}

#[derive(OutSlot)]
#[publishes(Shipment)]
struct Shipments;

/// How long a shipment that was not stored waits before it is tried again.
const RETRY_DELAY: Duration = Duration::from_secs(30);

/// Ships each paid order through the subject of its region. A region whose subject the
/// `SHIPMENTS` stream does not store is refused by the server, as is every shipment while the
/// stream is missing: the order waits on its stream and is tried again.
#[subscriber(JetStreamSubject::new("orders.paid", "ORDERS").durable("shipper"))]
async fn ship(order: &Order, Out(shipments): Out<impl Publisher, Shipments>) -> HandlerOutcome {
    let sent = shipments
        .message(&Shipment { order_id: order.id })
        .to(format!("shipments.{}", order.region))
        .publish()
        .await;
    match sent {
        Ok(()) => HandlerOutcome::ack(),
        Err(err) => {
            tracing::error!(order.id, region = %order.region, %err, "the shipment was not stored");
            HandlerOutcome::retry_after(RETRY_DELAY)
        }
    }
}

/// The dispatcher reads every region the `SHIPMENTS` stream stores.
#[subscriber(JetStreamSubject::new("shipments.*", "SHIPMENTS").durable("dispatcher"))]
async fn dispatch(shipment: &Shipment) -> HandlerOutcome {
    tracing::info!(shipment.order_id, "shipment dispatched");
    HandlerOutcome::ack()
}

// --8<-- [start:policy]
#[ruststream::app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("shipping", "0.1.0")).with_broker(
        NatsBroker::new("nats://localhost:4222"),
        |b| {
            // Every shipment must be stored by SHIPMENTS; a subject it does not store is an
            // error of the publish, not a message written somewhere else.
            b.include(ship)
                // An order still not shipped on its third delivery is set aside for a person; a
                // stream over `dead.*` keeps it, see the retries guide.
                .max_attempts(nonzero!(3u32))
                .dead_letter("dead.shipments")
                .out(
                    Shipments,
                    JetStreamPublish::default().expect_stream("SHIPMENTS"),
                )
                .include(dispatch)
        },
    )
}
// --8<-- [end:policy]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_nats::prelude::*;

    use super::{Order, RETRY_DELAY, Shipment, app};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shipment_the_stream_stores_is_dispatched() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<NatsBroker>()
            .message(&Order {
                id: 1,
                region: "eu".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .published::<Shipment>("shipments.eu")
            .assert_called_once()
            .with(&Shipment { order_id: 1 })
            .with_header("Nats-Expected-Stream", "SHIPMENTS");
        tb.broker::<NatsBroker>()
            .subscriber("shipments.*")
            .assert_called_once()
            .with(&Shipment { order_id: 1 })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_subject_the_stream_does_not_store_is_dead_lettered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<NatsBroker>()
            .message(&Order {
                id: 2,
                region: "eu.north".to_owned(),
            })
            .publish()
            .await?;
        for _ in 0..2 {
            tb.advance(RETRY_DELAY).await?;
        }

        tb.broker::<NatsBroker>()
            .published::<Shipment>("shipments.eu.north")
            .assert_not_called();
        tb.broker::<NatsBroker>()
            .subscriber("orders.paid")
            .assert_called(3);
        tb.broker::<NatsBroker>()
            .published::<Order>("dead.shipments")
            .assert_called_once();
        tb.broker::<NatsBroker>()
            .subscriber("shipments.*")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }
}
