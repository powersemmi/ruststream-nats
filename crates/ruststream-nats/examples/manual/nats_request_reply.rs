//! The service of `examples/nats_request_reply.rs` written without `#[subscriber]`: each body
//! implements `Handle` and declares its slot in the injections arena, and the requester bounds its
//! slot's publisher with `Requester`.
//!
//! ```text
//! nats stream add ORDERS --subjects 'orders.placed' --defaults
//! cargo test --example manual_nats_request_reply --features testing
//! cargo run --example manual_nats_request_reply --features testing -- run
//! ```

use std::future::{Future, ready};
use std::process::ExitCode;
use std::time::Duration;

use ruststream::runtime::RequestError;
use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "orders.placed")]
struct Order {
    id: u64,
    item: String,
}

/// What the price service is sent.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "prices.quote", response = Quote)]
struct PriceRequest {
    item: String,
}

/// What the price service returns.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Quote {
    cents: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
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
struct Price;

impl<Entry> Handle<Order, (), Outs<(Entry,)>> for Price
where
    Entry: OutEntry<Pricing, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let pricing = outs.get(Pricing);
        let request = PriceRequest {
            item: order.item.clone(),
        };
        let quote = pricing
            .message(&request)
            .request()
            .response()
            .await
            .map_err(|err| {
                tracing::warn!(order.id, %err, "no price");
                match err {
                    RequestError::Decode(_) => HandlerOutcome::drop(),
                    _ => HandlerOutcome::retry(),
                }
            })?;
        let priced = Priced {
            id: order.id,
            cents: quote.cents,
        };
        pricing
            .message(&priced)
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
    }
}
// --8<-- [end:request]

/// The price service: every item costs 2.50 here. `prices.unrouted` takes the response to a message
/// that names no inbox.
struct QuotePrice;

impl Handle<PriceRequest, Quote> for QuotePrice {
    fn handle(
        &self,
        request: &PriceRequest,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Quote, HandlerOutcome>> {
        tracing::info!(item = %request.item, "quoting");
        ready(Ok(Quote { cents: 250 }))
    }
}

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        NatsBroker::new("nats://localhost:4222"),
        |b| {
            let placed = JetStreamSubject::new("orders.placed", "ORDERS").durable("pricer");
            let quotes = subscriber("prices.quote", QuotePrice)
                .reply()
                .to("prices.unrouted")
                .build();
            // The request policy pairs into a publisher that sends requests, and publishes too.
            b.include(subscriber(placed, Price).build())
                .out(Pricing, Request.timeout(Duration::from_secs(2)))
                .include(quotes)
                .out_reply(Publish)
                .transform(ToRequester)
        },
    )
}
// --8<-- [end:app]

fn main() -> ExitCode {
    run_main(app)
}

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
