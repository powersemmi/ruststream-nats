---
sidebar_position: 5
title: max_deliver
description: "max_deliver is how many times the server delivers a message of a JetStream consumer; a retry of the last delivery goes to the dead letter."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# max_deliver

[`max_deliver(n)`](api:ruststream_nats::JetStreamSubject::max_deliver) is how many times the server delivers a message of this consumer before it stops.

A retry of the last delivery goes to the [dead-letter subject](./dead-letters.md) that the mount site names.
The dead letter is the message published to that subject.

## Example

A stock reservation gets five deliveries.
The order that still fails on the fifth one goes to `warehouse.dead`, where a second subscription reads it.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_settlement_max_deliver.rs#service"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_settlement_max_deliver.rs#service"
```

</TabItem>
</Tabs>

## The setting

It is a setting of the consumer, so [`JetStreamSubject`](../subscriptions/jetstream-subject.md) carries it, and the server keeps it with the consumer.
A descriptor that names no limit keeps what the consumer has, and a new consumer has no limit.
A named limit is written to the consumer, an existing [durable](../subscriptions/durable.md) included.
The value is a [`NonZeroU32`](https://doc.rust-lang.org/std/num/type.NonZeroU32.html): a literal written with `nonzero!` is checked while the crate compiles.
The subscription reads the consumer's limit when it opens.
A limit changed on the server while the service runs is learned at the next start.

## The spent delivery

A delivery is spent at the smaller of the consumer's limit and the registration's [`max_attempts`](./retries.md).
The consumer's limit counts also when an operator set it.
A retry of a spent delivery goes to the dead letter: the crate publishes it, the stream confirms it, and only then is the original acknowledged.
With a limit on the consumer and no `max_attempts`, the dead letter leaves on the last delivery.
A [`retry_after`](./retry-after.md) there leaves at once, since the server delivers the message no more.

Without a dead letter, `max_attempts` terminates the delivery.
The server's limit alone leaves the message in the stream, unread.
The server reports it with its `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES` advisory.
So a consumer with a limit names a dead letter.

## What the server counts

The server counts every delivery: the first one, each retry, a redelivery after [`ack_wait`](./ack-wait.md), and a message read ahead of a handler that never ran.
A delivery the handler never answers on the last count goes nowhere: the process crashed, or `ack_wait` ran out.
The message stays in the stream, and the server sends its advisory.
For the same reason a limit close to one leaves healthy messages behind after crashes.

## A dead letter with no limit

A dead letter may be declared where no limit is named: no `max_attempts`, no `max_deliver`, none on the consumer.
There `retry()` sends the message to the dead letter at once, and a `retry_after` comes back without end.
The service warns about it at start.
So name a limit beside a dead letter.
