//! Request-reply over Core NATS: a handler sends a request through its `Requester` slot and
//! awaits the response, which NATS routes back to the request's inbox.
//!
//! The price service responds in the same app here; any NATS responder does it the same way,
//! `nats reply prices.quote '{"cents":250}'` included.
//!
//! ```text
//! nats stream add ORDERS --subjects 'orders.placed' --defaults
//! cargo test --example nats_request_reply --features testing
//! cargo run --example nats_request_reply --features testing -- run
//! ```

use std::time::Duration;

use ruststream::runtime::RequestError;
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.placed")]
struct Order {
    id: u64,
    item: String,
}

/// What the price service is sent.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "prices.quote", response = Quote)]
struct PriceRequest {
    item: String,
}

/// What the price service returns.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Quote {
    cents: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.priced")]
struct Priced {
    id: u64,
    cents: u64,
}

// --8<-- [start:request]
#[derive(OutSlot)]
#[publishes(PriceRequest, Priced)]
struct Pricing;

/// Requests the price service for the price of the order's item, then publishes the priced order
/// through the same slot. No response within two seconds puts the order back in its stream.
#[subscriber(JetStreamSubject::new("orders.placed", "ORDERS").durable("pricer"))]
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let request = PriceRequest {
        item: order.item.clone(),
    };
    let quote = match pricing.message(&request).request().response().await {
        Ok(quote) => quote,
        Err(RequestError::Decode(err)) => {
            tracing::warn!(order.id, %err, "the response is not a quote");
            return HandlerOutcome::drop();
        }
        Err(err) => {
            tracing::warn!(order.id, %err, "no price, redelivering");
            return HandlerOutcome::retry();
        }
    };
    let priced = Priced {
        id: order.id,
        cents: quote.cents,
    };
    if pricing.message(&priced).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}
// --8<-- [end:request]

/// The price service: every item costs 2.50 here. `prices.unrouted` takes the response to a message
/// that names no inbox.
#[subscriber("prices.quote", reply("prices.unrouted"))]
async fn quote_price(request: &PriceRequest) -> Quote {
    tracing::info!(item = %request.item, "quoting");
    Quote { cents: 250 }
}

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        NatsBroker::new("nats://localhost:4222"),
        |b| {
            // The request policy pairs into a publisher that sends requests, and publishes too.
            b.include(price)
                .out(Pricing, Request.timeout(Duration::from_secs(2)))
                .include(quote_price)
                .out_reply(Publish)
                .transform(ToRequester)
        },
    )
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_nats::prelude::*;

    use super::{Order, Priced, app};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_order_is_priced_by_the_price_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<NatsBroker>()
            .message(&Order {
                id: 4,
                item: "lamp".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, cents: 250 });
        tb.broker::<NatsBroker>()
            .subscriber("prices.quote")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<NatsBroker>()
            .subscriber("orders.placed")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }
}
