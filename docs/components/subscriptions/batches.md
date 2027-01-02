---
sidebar_position: 9
title: Batches
description: "A slice handler takes a batch: up to the mount site's size, gathered from JetStream pull requests, or a Core NATS batch the client assembles."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Batches

A slice handler takes a batch: up to the mount site's size, gathered from JetStream pull requests, or a Core NATS batch the client assembles.

A handler over `&[T]` is a batch handler, and [`batch(n)`](api:ruststream::runtime::SubscriberSettings::batch) at the mount site is its largest batch.
On a [`JetStreamSubject`](./jetstream-subject.md) the consumer asks the server for up to `n` messages in pull requests.
A batch takes what the consumer has, up to `n`, and does not wait to fill.
Over a slow link or a busy server, some of the waiting messages may come in the next batch.
It is handed over once the server has nothing more to give, also when the consumer's [`max_ack_pending`](./max-ack-pending.md) is what stops it.
One case waits: a batch that found the queue empty asks for all it may hold, and where more arrives than `max_ack_pending` leaves room for, the batch is handed over once `pull_expires` runs out.
No pull stays open past its batch, so no message waits in the client while the handler works.
An empty batch waits for a message for [`pull_expires`](api:ruststream_nats::JetStreamSubject::pull_expires), 5 seconds by default, and then asks again.
The server ends such a fetch at once when the pulls of other replicas already wait for all that is pending; the next one is sent 100 ms later.
A subscription that finds nothing may ask the server about its consumer, at most once in `pull_expires`, to learn whether the queue is empty.
The question takes the right to publish to `$JS.API.CONSUMER.INFO.<stream>.<consumer>`; without it batches still come, the subscription logs one warning, and it cannot learn that its consumer is gone.
Where the server does not say that a pull is over, the batch ends once nothing has come for `pull_expires` and 5 seconds more.
`pull_expires` takes a [`NonZeroDuration`](api:ruststream_nats::NonZeroDuration), because a fetch that expires at once would spin.
A consumer's `max_batch` below `n` makes one batch out of several pulls: it is handed over at `n`, when nothing is left, or after the pull during which `pull_expires` passed since the first one.
A batch never holds more than the consumer's `max_ack_pending`, even where `n` is larger.
The consumer's `max_expires` shortens the default wait.
A `pull_expires` named above `max_expires` fails the first batch read and ends the subscription.
Any other pull the server or the client refuses is logged and asked again after a pause: 100 ms, doubled with each further refusal up to 5 seconds, until a batch arrives.
Messages already gathered are handled first.
After a pull the server refused, the subscription asks the server about its consumer before it sends the next one.
It ends with one closing error when the consumer or its stream is deleted, when the consumer is deleted and made anew, or when its `max_batch` or `max_expires` now forbids the pull.
[`on_subscription_end`](api:ruststream::runtime::RustStream::on_subscription_end) says what the service does then.
After that end the new consumer is read once the service restarts, which `SubscriptionEnd::FailFast` and a supervisor give.
A consumer deleted and made anew while no pull is open, for example while the handler runs, refuses nothing, and the subscription goes on with the new one.
A leader change or a server restart leaves the subscription reading.
A question nothing answers is repeated after a later refusal, at most once in `pull_expires`.
Core NATS has no batch on the wire, so the client collects up to `n` deliveries and closes a short batch 10 ms after its first one.
[`CoreSubject::batch_wait`](api:ruststream_nats::CoreSubject::batch_wait) and [`CoreWildcard::batch_wait`](api:ruststream_nats::CoreWildcard::batch_wait) change that wait.
A Core NATS batch still waiting when the service stops never reaches the handler, and its messages are lost, so a longer wait puts more of them at risk.
The subscription delivers batches itself, on JetStream and on Core NATS: mount the handler with `.batch(n)`, and [`Buffered`](api:ruststream::Buffered) over the subscription does not build.
One outcome settles every message of the batch.
A `Vec<HandlerOutcome>` settles message `i` with outcome `i`.
In the manual form the body is an `impl Handle<[T]>`, where `Ok(())` acknowledges the batch and `Err(outcomes)` settles message by message.

## Example

Three orders waiting in the stream arrive in one call.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_subscriptions_batches.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_subscriptions_batches.rs#batch"
```

</TabItem>
</Tabs>
