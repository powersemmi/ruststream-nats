//! The service of the Request-reply guide: an orders service that requests from a pricing service the
//! price of each order and waits for the response, and the pricing service that responds on the
//! request's inbox.
//!
//! ```text
//! docker compose -f docker-compose.test.yml up -d --wait
//! nats() { docker run --rm --network container:ruststream-nats natsio/nats-box nats "$@"; }
//! nats stream add ORDERS --subjects 'orders.placed' --defaults
//! nats stream add DEAD --subjects 'dead.*' --defaults
//! cargo run --example guide_request_reply --features testing,ruststream/logging -- run
//! nats pub orders.placed '{"id":1,"sku":"book"}'
//! ```

use std::time::Duration;

use ruststream::runtime::RequestError;
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

// --8<-- [start:responder]
/// What the orders service requests from the pricing service.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "prices.quote", response = Price)]
struct PriceRequest {
    sku: String,
}

/// The pricing service's response, sent to the inbox of the request.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Price {
    sku: String,
    cents: u64,
}

/// The catalogue the pricing service responds from.
fn price_of(sku: &str) -> Option<u64> {
    match sku {
        "book" => Some(1250),
        "pen" => Some(150),
        _ => None,
    }
}

#[derive(OutSlot)]
#[publishes(Price)]
struct Responses;

#[subscriber(CoreSubject::new("prices.quote").queue_group("pricing"))]
async fn quote(
    request: &PriceRequest,
    ctx: &mut Context<'_>,
    Out(responses): Out<impl Publisher, Responses>,
) -> HandlerOutcome {
    let Some(inbox) = ctx.headers().reply_to().map(str::to_owned) else {
        tracing::warn!(request.sku, "a request without an inbox dropped");
        return HandlerOutcome::drop();
    };
    let Some(cents) = price_of(&request.sku) else {
        tracing::info!(request.sku, "no price for the item, no response");
        return HandlerOutcome::drop();
    };
    let price = Price {
        sku: request.sku.clone(),
        cents,
    };
    if let Err(err) = responses.message(&price).to(inbox).publish().await {
        // Core NATS redelivers nothing, and the requester's timeout ends its wait.
        tracing::error!(request.sku, %err, "the response is lost");
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}
// --8<-- [end:responder]

// --8<-- [start:requester]
/// How long the orders service waits for a price.
const PRICING_TIMEOUT: Duration = Duration::from_secs(2);

/// How long an order waits before it requests its price again.
const RETRY_DELAY: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders.placed")]
struct Order {
    id: u64,
    sku: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders.priced")]
struct Priced {
    order: u64,
    cents: u64,
}

#[derive(OutSlot)]
#[publishes(PriceRequest)]
struct Pricing;

#[subscriber(
    JetStreamSubject::new("orders.placed", "ORDERS").durable("pricer"),
    reply
)]
async fn price_order(
    order: &Order,
    Out(pricing): Out<impl Requester, Pricing>,
) -> Result<Priced, HandlerOutcome> {
    let request = PriceRequest {
        sku: order.sku.clone(),
    };
    let price = match pricing.message(&request).request().response().await {
        Ok(price) => price,
        Err(RequestError::Decode(err)) => {
            tracing::warn!(order.id, %err, "the response is not a price");
            return Err(HandlerOutcome::drop());
        }
        Err(err) => {
            tracing::warn!(order.id, %err, "no price, the order sends its request again later");
            return Err(HandlerOutcome::retry_after(RETRY_DELAY));
        }
    };
    tracing::info!(order.id, price.cents, "order priced");
    Ok(Priced {
        order: order.id,
        cents: price.cents,
    })
}
// --8<-- [end:requester]

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        NatsBroker::new("nats://localhost:4222"),
        |b| {
            b.include(quote)
                .out(Responses, Publish)
                .include(price_order)
                // An order still not priced on its fifth delivery is set aside for a person; a
                // stream over `dead.*` keeps it, see the retries guide.
                .max_attempts(nonzero!(5u32))
                .dead_letter("dead.orders")
                .out_reply(Publish)
                .out(Pricing, Request.timeout(PRICING_TIMEOUT))
        },
    )
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_nats::prelude::*;

    use super::{Order, PriceRequest, Priced, RETRY_DELAY, app};

    #[tokio::test(start_paused = true)]
    async fn an_order_is_priced_by_the_pricing_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<NatsBroker>()
            .message(&Order {
                id: 1,
                sku: "book".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .subscriber("prices.quote")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<NatsBroker>()
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced {
                order: 1,
                cents: 1250,
            });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_item_without_a_price_is_requested_again_later() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<NatsBroker>()
            .message(&Order {
                id: 2,
                sku: "kite".to_owned(),
            })
            .publish()
            .await?;

        // The pricing service has no price and does not respond, so the request times out.
        tb.broker::<NatsBroker>()
            .subscriber("prices.quote")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.broker::<NatsBroker>()
            .subscriber("orders.placed")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(RETRY_DELAY));
        tb.broker::<NatsBroker>()
            .published::<Priced>("orders.priced")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_response_the_client_refuses_drops_the_request() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let mut request = HeaderMap::new();
        request.insert("reply-to", "no such inbox");
        tb.broker::<NatsBroker>()
            .message(&PriceRequest {
                sku: "book".to_owned(),
            })
            .with_headers(request)
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .subscriber("prices.quote")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_that_is_never_priced_is_dead_lettered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 3,
            sku: "kite".to_owned(),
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
