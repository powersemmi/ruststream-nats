//! The two vocabularies the preludes keep apart.
//!
//! A handler body imports the core prelude and names capability traits; a routes file imports this
//! one and names policies. This prelude therefore has to deliver both halves: the core's trait
//! vocabulary unchanged through its glob, and the crate's policies under the uniform mount-site
//! names. Each probe below asks for one name in the position its vocabulary gives it, so a
//! re-export that shifted a name would fail here rather than in a user's file.

use std::time::Duration;

use ruststream_nats::prelude::*;

/// The routes-side name: `Publish` is this broker's plain publish policy, a value a mount site
/// attaches. Uniform across brokers, which is what lets a routes file read the same whichever
/// transport it was written against.
fn _publish_is_this_brokers_policy() {
    // Both positions have to be the policy: a name that resolved to a trait would fail in the
    // type position, and a name that resolved to anything else would fail in the value position.
    let _: Publish = Publish;
}

/// `JetStreamPublish` keeps its own name: `JetStream` is the concept, not this broker's word for
/// one.
fn _jetstream_publish_is_a_policy_too() {
    let _: JetStreamPublish = JetStreamPublish::default();
}

/// The body-side name: `Publisher` is the core's publish capability, the bound a `#[subscriber]`
/// handler writes on an injected slot (`Out<impl Publisher>`). It must survive this glob.
fn _publisher_is_the_core_capability<T: Publisher>() {}

/// `Request` is the policy of a slot that sends requests, under the name every broker with a `Requester`
/// gives it.
fn _request_is_this_brokers_policy() {
    let _: Request = Request;
}

/// `Requester` is the capability this prelude deliberately carries beside the core's: a handler
/// bounding a slot with it compiles here because NATS correlates replies natively.
fn _requester_is_the_core_capability<T: Requester>() {}

/// `RequestReply` is deprecated, and a service written before `Requester` still bounds its slot
/// with it, so the prelude carries it until it is removed.
#[allow(deprecated)] // the deprecated name is the subject
mod the_deprecated_request_capability {
    use super::*;

    fn _request_reply_is_still_carried<T: RequestReply>() {}

    #[subscriber("prices.asked")]
    async fn ask(_id: &u64, Out(pricing): Out<impl RequestReply>) -> HandlerOutcome {
        let request = ruststream::OutgoingMessage::new("prices", Default::default());
        match pricing.request(request, Duration::from_secs(1)).await {
            Ok(_) => HandlerOutcome::ack(),
            Err(_) => HandlerOutcome::drop(),
        }
    }

    fn _a_slot_bounded_by_it_mounts_with_publish() -> RustStream {
        RustStream::new(AppInfo::new("prices", "0.1.0"))
            .with_broker(NatsBroker::new("nats://localhost:4222"), |b| {
                b.include(ask).out(DefaultSlot, Publish)
            })
    }
}

/// `PublishPolicy` is the core's declaration half of a publisher; this crate's policies implement
/// it rather than replacing the name.
fn _publish_policy_is_the_core_trait<T: PublishPolicy<C>, C: ruststream::ConnectedBroker>() {}

/// The one body-side name this crate adds. A handler that sets a per-message `JetStream` setting
/// names the options type in its bound and reaches the steps through this glob, so both halves
/// have to arrive together or that body does not compile in a service's file.
fn _jetstream_options_and_its_steps_arrive_together<
    Pub: Publisher<Options = JetStreamOptions>,
    Builder: JetStreamPublishSteps,
>() {
}
