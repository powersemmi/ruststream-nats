//! The service the Testing guide tests, written without the macros.
//!
//! ```text
//! cargo test --example manual_guide_testing --features testing
//! docker compose -f docker-compose.test.yml up -d --wait
//! NATS_TEST_URL=nats://localhost:4222 cargo test --example manual_guide_testing --features testing
//! ```

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::future::{Future, ready};
use std::process::ExitCode;
use std::time::Duration;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_nats::prelude::*;
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "../../../tests/live/mod.rs"]
mod live;

// --8<-- [start:service]
/// The largest payment the bank settles at once; a larger one is held.
const INSTANT_LIMIT_CENTS: u64 = 100_000;

/// How long a held payment waits before the service asks the bank again.
const HOLD: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Payment {
    id: u64,
    card: String,
    amount_cents: u64,
}

impl OutgoingDestination for Payment {
    type Form = FixedName;

    const DESTINATION: &'static str = "card.payments";
}

impl MessageHeaders for Payment {
    type Contract = NoHeaders;
}

impl MessageInfo for Payment {
    const NAME: &'static str = "Payment";
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Receipt {
    payment: u64,
    amount_cents: u64,
}

impl OutgoingDestination for Receipt {
    type Form = FixedName;

    const DESTINATION: &'static str = "card.receipts";
}

impl MessageHeaders for Receipt {
    type Contract = NoHeaders;
}

impl MessageInfo for Receipt {
    const NAME: &'static str = "Receipt";
}

struct Charge;

impl Handle<Payment, Receipt> for Charge {
    fn handle(
        &self,
        payment: &Payment,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Receipt, HandlerOutcome>> {
        if payment.card.is_empty() {
            tracing::warn!(payment.id, "payment without a card dropped");
            return ready(Err(HandlerOutcome::drop()));
        }
        if payment.amount_cents > INSTANT_LIMIT_CENTS {
            tracing::info!(payment.id, "payment held by the bank");
            return ready(Err(HandlerOutcome::retry_after(HOLD)));
        }
        tracing::info!(payment.id, "payment charged");
        ready(Ok(Receipt {
            payment: payment.id,
            amount_cents: payment.amount_cents,
        }))
    }
}

fn service(broker: NatsBroker) -> RustStream {
    RustStream::new(AppInfo::new("payments", "0.1.0")).with_broker(broker, |b| {
        b.include(
            subscriber(
                JetStreamSubject::new("card.payments", "CARD_PAYMENTS").durable("charger"),
                Charge,
            )
            .reply()
            .build(),
        )
        .max_attempts(nonzero!(3u32))
        .dead_letter("card.review")
    })
}

fn app() -> RustStream {
    service(NatsBroker::new("nats://localhost:4222"))
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:service]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use async_nats::jetstream::stream::Config as StreamConfig;
    use ruststream::testing::{Outcome, TestApp};
    use ruststream::{Broker, ConnectedBroker};
    use ruststream_nats::prelude::*;

    use super::{HOLD, Payment, Receipt, live, service};

    fn payment(id: u64, amount_cents: u64) -> Payment {
        Payment {
            id,
            card: "4242".to_owned(),
            amount_cents,
        }
    }

    // --8<-- [start:in_process]
    #[tokio::test]
    async fn a_payment_gets_a_receipt() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(NatsBroker::new("nats://localhost:4222"))).await?;
        a_charged_payment_gets_its_receipt(tb).await
    }

    async fn a_charged_payment_gets_its_receipt(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
        tb.broker::<NatsBroker>()
            .message(&payment(1, 2_500))
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .subscriber("card.payments")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<NatsBroker>()
            .published::<Receipt>("card.receipts")
            .assert_called_once()
            .with(&Receipt {
                payment: 1,
                amount_cents: 2_500,
            });
        tb.shutdown().await?;
        Ok(())
    }
    // --8<-- [end:in_process]

    // --8<-- [start:declined]
    #[tokio::test]
    async fn a_payment_without_a_card_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(NatsBroker::new("nats://localhost:4222"))).await?;
        let no_card = Payment {
            card: String::new(),
            ..payment(2, 2_500)
        };

        tb.broker::<NatsBroker>()
            .message(&no_card)
            .publish()
            .await?;

        tb.broker::<NatsBroker>()
            .subscriber("card.payments")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.broker::<NatsBroker>()
            .published::<Receipt>("card.receipts")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }
    // --8<-- [end:declined]

    // --8<-- [start:held]
    #[tokio::test(start_paused = true)]
    async fn a_payment_the_bank_keeps_holding_goes_to_review() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(NatsBroker::new("nats://localhost:4222"))).await?;
        let held = payment(3, 250_000);

        tb.broker::<NatsBroker>().message(&held).publish().await?;
        tb.broker::<NatsBroker>()
            .subscriber("card.payments")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(HOLD));

        // The consumer holds the payment and delivers it again once `HOLD` has passed.
        tb.advance(HOLD).await?;
        tb.broker::<NatsBroker>()
            .subscriber("card.payments")
            .assert_called(2);

        // The third delivery is the last one: it goes to the review subject as it arrived.
        tb.advance(HOLD).await?;
        assert_eq!(
            tb.broker::<NatsBroker>()
                .subscriber("card.payments")
                .outcomes(),
            [Outcome::Nack, Outcome::Nack, Outcome::Nack],
        );
        tb.broker::<NatsBroker>()
            .published::<Payment>("card.review")
            .assert_called_once()
            .with(&held);
        tb.shutdown().await?;
        Ok(())
    }
    // --8<-- [end:held]

    // --8<-- [start:live]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_payment_gets_a_receipt_on_a_server() -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url("NATS_TEST_URL") else {
            return Ok(());
        };
        // The stream is the server's state: the test creates it, replacing what an interrupted
        // run left behind, and deletes it afterwards.
        let admin = NatsBroker::new(url.as_str()).connect().await?;
        let jetstream = admin.jetstream();
        let _ = jetstream.delete_stream("CARD_PAYMENTS").await;
        jetstream
            .create_stream(StreamConfig {
                name: "CARD_PAYMENTS".to_owned(),
                subjects: vec!["card.payments".to_owned()],
                ..StreamConfig::default()
            })
            .await?;

        let tb = TestApp::start_live(service(NatsBroker::new(url.as_str()))).await;
        let outcome = match tb {
            Ok(tb) => a_charged_payment_gets_its_receipt(tb).await,
            Err(err) => Err(err.into()),
        };

        jetstream.delete_stream("CARD_PAYMENTS").await?;
        admin.shutdown().await?;
        outcome
    }
    // --8<-- [end:live]
}
