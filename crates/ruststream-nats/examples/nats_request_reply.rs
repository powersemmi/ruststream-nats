//! Request-reply over Core NATS: a handler sends a request through its `Requester` slot and
//! awaits the response, which NATS routes back to the request's inbox.
//!
//! The price service responds in the same app here; any NATS responder does it the same way,
//! `nats reply prices.quote '{"cents":250}'` included.
//!
//! ```text
//! cargo test --example nats_request_reply --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! nats() { docker run --rm --network container:ruststream-nats natsio/nats-box nats "$@"; }
//! nats stream add ORDERS --subjects 'orders.placed' --defaults
//! nats stream add DEAD --subjects 'dead.*' --defaults
//! cargo run --example nats_request_reply --features testing,ruststream/logging -- run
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
/// How long an order waits before it asks for its price again.
const RETRY_DELAY: Duration = Duration::from_secs(30);

#[derive(OutSlot)]
#[publishes(PriceRequest, Priced)]
struct Pricing;

/// Requests the price service for the price of the order's item, then publishes the priced order
/// through the same slot. An order with no response within two seconds waits on its stream, held
/// by the server, and is delivered again.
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
            tracing::warn!(order.id, %err, "no price, asking again later");
            return HandlerOutcome::retry_after(RETRY_DELAY);
        }
    };
    let priced = Priced {
        id: order.id,
        cents: quote.cents,
    };
    if pricing.message(&priced).publish().await.is_err() {
        return HandlerOutcome::retry_after(RETRY_DELAY);
    }
    HandlerOutcome::ack()
}
// --8<-- [end:request]

/// The price service: it has a price for the lamp only, 2.50, and does not respond for anything
/// else. `prices.unrouted` takes the response to a message that names no inbox.
#[subscriber("prices.quote", reply("prices.unrouted"))]
async fn quote_price(request: &PriceRequest) -> Result<Quote, HandlerOutcome> {
    if request.item != "lamp" {
        tracing::info!(item = %request.item, "no price for the item, no response");
        return Err(HandlerOutcome::drop());
    }
    tracing::info!(item = %request.item, "quoting");
    Ok(Quote { cents: 250 })
}

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        NatsBroker::new("nats://localhost:4222"),
        |b| {
            // The request policy pairs into a publisher that sends requests, and publishes too.
            b.include(price)
                // An order still not priced on its fifth delivery is set aside for a person; a
                // stream over `dead.*` keeps it, see the retries guide.
                .max_attempts(nonzero!(5u32))
                .dead_letter("dead.orders")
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

    use super::{Order, Priced, RETRY_DELAY, app};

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

    #[tokio::test(start_paused = true)]
    async fn an_order_that_is_never_priced_is_dead_lettered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 5,
            item: "kite".to_owned(),
        };
        tb.broker::<NatsBroker>().message(&order).publish().await?;
        for _ in 0..4 {
            tb.advance(RETRY_DELAY).await?;
        }

        tb.broker::<NatsBroker>()
            .subscriber("orders.placed")
            .assert_called(5);
        tb.broker::<NatsBroker>()
            .published::<Order>("dead.orders")
            .assert_called_once()
            .with(&order);
        tb.shutdown().await?;
        Ok(())
    }
}
