---
sidebar_position: 2
title: status
description: "status hands a publish the stream's acknowledgement: the stream, the sequence, and whether the deduplication window saw a repeat."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# status

[`status`](api:ruststream_nats::JetStreamPublishSteps::status) hands a publish the stream's acknowledgement: the stream, the sequence, and whether the deduplication window saw a repeat.

The step takes a closure, which runs once the stream has stored the message and before `publish` returns.
The closure receives a [`PublishAck`](api:ruststream_nats::PublishAck): `stream` names the stream that stored the message, `sequence` is its position there, and `duplicate` is true when the stream had already stored a message with the same [`message_id`](./message-id.md).
A refused message fails the publish with [`NatsError::JetStream`](api:ruststream_nats::NatsError::JetStream), and the closure does not run.
A publish without the step waits for the same acknowledgement and discards it.
A publish with it costs one allocation per call.
The step is part of [`JetStreamPublishSteps`](api:ruststream_nats::JetStreamPublishSteps), so it is there on a [`JetStreamPublisher`](api:ruststream_nats::JetStreamPublisher) and on a slot bounded `Out<impl Publisher<Options = JetStreamOptions>, Marker>`.
The publish is not cancel-safe: a future dropped after the message left loses the acknowledgement, and the message may or may not be stored.

## Example

A startup hook, which receives the publisher from `b.after_startup(JetStreamPublish::default(), hook)`, seeds the first order and logs where the stream stored it.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_jetstream.rs#publish_ack"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_jetstream.rs#publish_ack"
```

</TabItem>
</Tabs>
