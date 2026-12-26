---
sidebar_position: 3
title: Startup
description: "At startup the runtime dials the servers within connection_timeout, then opens each subscription; a JetStream one finds its stream or fails the start."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Startup

At startup the runtime dials the servers within `connection_timeout`, then opens each subscription; a JetStream one finds its stream or fails the start.

The connect is one dial of the `async-nats` client.
It covers the TCP connection, the TLS handshake and the login, and waits up to the [`connection_timeout`](./connect-options.md) of the options, five seconds by default.
A server that refuses the connection or does not answer in time fails startup with [`NatsError::Connect`](api:ruststream_nats::NatsError::Connect), and the service exits before it reads anything.

At startup the broker writes each Core NATS subscription to the connection and does not wait for the server to confirm it.
A message another connection publishes before the server has registered the subscription is not delivered to it.

A JetStream subscription looks up the stream its [`JetStreamSubject`](../subscriptions/jetstream-subject.md) names and creates its consumer there.
A [durable](../subscriptions/durable.md) consumer that already exists keeps its settings: what the service names it sets, and the rest stays as it is on the server.
The stream itself belongs to the server: it is created before the service starts, with `nats stream add` or through [`jetstream`](api:ruststream_nats::ConnectedNatsBroker::jetstream).
A stream the server lacks fails startup with [`NatsError::JetStream`](api:ruststream_nats::NatsError::JetStream).

In process, a [`TestApp`](../testing/index.md) test finds every stream a subscription names, so the missing stream and the connect timing are for a [live test](../testing/live.md).

## Example

The connect gives up after three seconds.
The tests in the same file start the service against a server: once before its stream exists, and once after.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_broker_startup.rs#broker"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_broker_startup.rs#broker"
```

</TabItem>
</Tabs>
