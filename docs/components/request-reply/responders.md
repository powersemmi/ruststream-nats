---
sidebar_position: 1
title: Responders
description: "A responder reads the request's inbox from the reply-to header and responds there through an injected publisher."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Responders

A responder reads the request's inbox from the `reply-to` header and responds there through an injected publisher.

NATS carries a request's inbox in the protocol's reply field, and this crate surfaces it on a Core delivery as the `reply-to` header.
The handler reads it with `ctx.headers().reply_to()`.
The response leaves through an `Out` slot with `.to(inbox)`, so the response type declares no subject of its own.
The response is an ordinary Core publish to the inbox, and the request waiting on that inbox receives it.
A message without an inbox was not a request, and a redelivery would not add one, so the handler drops it.
A responder reads a [`CoreSubject`](../subscriptions/core-subject.md), the bare name form, or a [`CoreWildcard`](../subscriptions/core-wildcard.md).
On a JetStream delivery the reply field is the consumer's acknowledgement subject, so no `reply-to` header is surfaced there.
Any NATS client's request reaches the responder: `nats request`, or a [`Requester`](./index.md) slot of another service.
With a queue group on the subscription, each request goes to one member of the group.
A responder whose response is a reply type can leave the inbox to the core's [`ToRequester`](api:ruststream::runtime::ToRequester) transform: `.out_reply(Publish).transform(ToRequester)`.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_request_reply_responder.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_request_reply_responder.rs#responder"
```

</TabItem>
</Tabs>
