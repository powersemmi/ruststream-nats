---
sidebar_position: 6
title: Dead letters
description: "dead_letter names the subject a spent delivery is published to; on JetStream the original is acknowledged once the stream has confirmed the dead letter."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Dead letters

[`dead_letter(subject)`](api:ruststream::runtime::RouterWith::dead_letter) names the subject a spent delivery is published to.
The dead letter is the message published to that subject.
On a JetStream consumer with no limit anywhere, a dead letter takes the first `retry()`, and a `retry_after` never ends: see [a dead letter with no limit](./max-deliver.md#a-dead-letter-with-no-limit).

It is declared at the mount site.
A retry of a spent delivery publishes it to the dead-letter subject instead of bringing it back, with the payload as it arrived.
NATS has no dead-letter mechanism of its own, so this serves both models, and a warning names the subscription that gave up.
On a Core subject the `n`-th delivery under [`max_attempts(n)`](./retries.md) is spent, the first one counted, and the framework publishes the dead letter.
On a JetStream consumer it is spent at the smaller of `max_attempts` and the consumer's [`max_deliver`](./max-deliver.md), and the crate publishes the dead letter itself.
Without a dead-letter subject, `max_attempts` terminates a spent JetStream delivery and ends a Core one.
A JetStream delivery that only the server's limit spends stays in the stream.

The dead-letter subject is an ordinary subject: a subscription of this service or of another one reads it.
It stays outside every pattern a subscription of the service reads, or the spent message arrives back at a handler.
The copy carries [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER).
On a Core subject it says how many deliveries the message had.

## The dead letter of a JetStream delivery

A stream that stores the dead-letter subject keeps the dead letter.
The crate publishes it, waits for the stream to confirm it, and then acknowledges the original.
While the dead letter is under way, the crate extends the original's deadline.
The [retries guide](../../guides/retries.md) keeps its dead letters in a stream over `dead.*`.
The subscription asks at start which stream stores the subject.
Where none does, or the server does not say, the crate publishes without a confirmation and warns once at start.
Such a dead letter is kept only if a subscription reads the subject at that moment.

The dead letter carries the headers the handler saw, with lower-case names.
So the original's `Nats-Msg-Id` and `Nats-Expected-Stream` do not act on the dead letter.
`x-ruststream-retry-count` is one up: a message that was never a copy reads 1, because the server counted its deliveries.
The crate publishes the dead letter itself, outside the app's publish pipeline.

A dead letter that is not confirmed leaves the original unacknowledged.
It comes back while the server has deliveries left.
At the limit an `error` names the stream and the sequence to fetch the message by.
The dead letter may then be on the dead-letter subject twice, so its reader expects a duplicate.

An orderly stop gives the dead letters under way at most half of its time.
What is left is an error with their count, and those originals stay unacknowledged.

## Example

The dead-letter subject is read by an ordinary subscription.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_retry.rs#dead_letter"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_retry.rs#dead_letter"
```

</TabItem>
</Tabs>
