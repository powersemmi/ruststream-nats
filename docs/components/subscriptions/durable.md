---
sidebar_position: 5
title: durable
description: "durable names a JetStream consumer: the server keeps its position across restarts, and subscriptions sharing it take messages in turn."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# durable

[`durable`](api:ruststream_nats::JetStreamSubject::durable) names a JetStream consumer: the server keeps its position across restarts, and subscriptions sharing it take messages in turn.

A named consumer lives on the server, apart from any subscription.
It remembers which messages were acknowledged, so a restarted service resumes after the last one and reads what arrived while it was down.
A consumer without a name is ephemeral and starts from its [deliver policy](./deliver-policy.md) on every startup.
Every replica of a service that reads through one durable shares its messages: each message goes to one of them, as in a [queue group](./queue-group.md).
At startup the subscription creates the consumer when the server has none, with the defaults of [`JetStreamSubject`](./jetstream-subject.md) for the settings the service leaves unnamed.
On a consumer that exists, what the service names it sets, and the rest stays as it is on the server, whether a previous run or `nats consumer add` put it there.
The subject is always named, through the [filter](./filter-subject.md), and a start that moves the filter logs a warning with both values.
The server fixes the [deliver policy](./deliver-policy.md) at creation, so naming another one fails startup.
Removing a setting from the code therefore leaves the consumer's value in place; change it in the code or with `nats consumer edit`.
The consumer has to be a pull consumer with explicit acknowledgement.
One with the same name that is not durable becomes durable and loses its `inactive_threshold`, so the server keeps it while the service is down.
A consumer that is missing, or that has exactly the settings the service would create it with, starts without the right to read it.
Any other one is read first, which takes the right to publish to `$JS.API.CONSUMER.INFO.<stream>.<name>`; without it startup fails and names that subject.
A server older than 2.10 is asked for the consumer on every start, so there the account always needs the right.
Replicas that share a durable name one filter and one policy.

## Example

Every replica bills through the consumer `billing`, and a restarted service resumes where the consumer stopped.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_subscriptions_durable.rs#descriptor"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_subscriptions_durable.rs#descriptor"
```

</TabItem>
</Tabs>
