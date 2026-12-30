---
sidebar_position: 9
title: Batches
description: "A slice handler takes a batch: one JetStream pull fetch of the mount site's size, or a Core NATS batch the client assembles."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Batches

A slice handler takes a batch: one JetStream pull fetch of the mount site's size, or a Core NATS batch the client assembles.

A handler over `&[T]` is a batch handler, and [`batch(n)`](api:ruststream::runtime::SubscriberSettings::batch) at the mount site is its largest batch.
On a [`JetStreamSubject`](./jetstream-subject.md) one batch is one pull request: the consumer asks the server for up to `n` messages.
The fetch takes what the consumer has, up to `n`, and does not wait to fill the batch.
A batch goes on while its messages arrive.
Where the server does not say that the pull is over, the batch ends once nothing has come for `pull_expires` and 5 seconds more.
A fetch that finds nothing waits for a message for [`pull_expires`](api:ruststream_nats::JetStreamSubject::pull_expires), 5 seconds by default, and is then sent again.
The server ends such a fetch at once when the pulls of other replicas already wait for all that is pending; the next one is sent 100 ms later.
`pull_expires` takes a [`NonZeroDuration`](api:ruststream_nats::NonZeroDuration), because a fetch that expires at once would spin.
A consumer's `max_batch` below `n` makes one batch out of several pulls: it is handed over at `n`, when nothing is left, or after the pull during which `pull_expires` passed since the first one.
A batch never holds more than the consumer's [`max_ack_pending`](./max-ack-pending.md), even where `n` is larger.
The consumer's `max_expires` shortens the default wait.
A `pull_expires` named above `max_expires` fails the first batch read and ends the subscription.
Any other pull the server or the client refuses is logged and asked again after a pause: 100 ms, doubled with each further refusal up to 5 seconds, until a batch arrives.
Core NATS has no batch on the wire, so the client collects up to `n` deliveries and closes a short batch 10 ms after its first one.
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
