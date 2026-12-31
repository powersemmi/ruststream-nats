---
sidebar_position: 4
title: Shutdown
description: "Shutdown waits for the handlers in flight and drains the connection; a publisher used afterwards reports NatsError::Closed."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Shutdown

Shutdown waits for the handlers in flight and drains the connection; a publisher used afterwards reports [`NatsError::Closed`](api:ruststream_nats::NatsError::Closed).

The runtime stops reading first and waits for the handlers that are still running.
The app's `shutdown_timeout` bounds that wait; with none set it waits for every handler.
Then the broker ends the connection.
The client only queues a publish or an acknowledgement, so the broker first waits until the queue is written and the server answers a request sent after it.
So a reply, a publish or an acknowledgement made before the shutdown reaches the server before the service exits.

The client's `request_timeout` bounds the write, ten seconds by default.
The [dead letters](../settlement/dead-letters.md#the-dead-letter-of-a-jetstream-delivery) the crate is still sending come first and get at most half of that time.
When some are not confirmed by then, the shutdown ends with `NatsError::Shutdown` and their count.
When the messages cannot be written in that time, as with a server that is gone, the shutdown ends with [`NatsError::Shutdown`](api:ruststream_nats::NatsError::Shutdown).
The server then has three seconds to answer, within the same bound.
The request goes to `$JS.API.INFO`, which a server answers with or without JetStream.
An account with a publish allow list includes this subject, and one with a subscribe allow list includes the client's inbox, `_INBOX.>` by default.
Without either right each shutdown takes those three seconds and logs a warning, and the server logs a permissions violation.
With messages still coming in, the last ones such a service sent may be lost at the shutdown.

When no answer comes while the client counts itself connected, the shutdown succeeds and logs the warning, and the last messages may not have arrived.
With no answer and the client disconnected, it ends with `NatsError::Shutdown`.
A client that reconnects during the shutdown ends it with `NatsError::Shutdown` too, since what was written to the old connection may be lost.
A break the client recovered from before the shutdown began goes unnoticed.

The broker marks the connection closed before it drains.
A publisher taken earlier keeps pointing at the connection, and a publish through it returns `NatsError::Closed` with the subject it was asked to reach.
The refusal hands the unsent message back, so a caller can send it elsewhere.
It never sends into a connection that is going away.

A clean shutdown returns once the client takes nothing more.
Settling a JetStream delivery kept past it returns [`AckError::Broker`](api:ruststream::AckError::Broker), and the server delivers that message again under the consumer's own settings.

A tool that drives the broker by hand receives a [`ClosedNatsBroker`](api:ruststream_nats::ClosedNatsBroker) from the shutdown.
It carries what the connection did over its life: [`messages_sent`](api:ruststream_nats::ClosedNatsBroker::messages_sent), [`messages_received`](api:ruststream_nats::ClosedNatsBroker::messages_received) and [`connects`](api:ruststream_nats::ClosedNatsBroker::connects), reconnects included.

## Example

Shutdown gives the handlers ten seconds, and the shipments they replied with reach the server before the service exits.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_broker_shutdown.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_broker_shutdown.rs#app"
```

</TabItem>
</Tabs>
