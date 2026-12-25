---
title: Requester
description: "A handler sends a request over Core NATS with the message builder and reads the response, or learns from RequestError why there is none."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Requester

[`Requester`](api:ruststream::Requester) lets a handler send a request over Core NATS and read the response another service publishes to the request's inbox.

A request is a message type that names its response: `#[outgoing(name = "prices.quote", response = Quote)]`.
A handler bounds its slot `Out<impl Requester, Slot>`, and the mount site binds [`NatsRequest`](api:ruststream_nats::NatsRequest), `Request` in the prelude.
The policy pairs into a [`NatsRequester`](api:ruststream_nats::NatsRequester), which sends requests and also publishes what the slot's `#[publishes(..)]` list admits.

The message builder ends in [`request`](api:ruststream::runtime::PublishBuilder::request).
`request().response().await` sends the request and returns the decoded response.
`request().await` returns the [sent request](api:ruststream::runtime::SentRequest), and its `response()` waits for the response.
A response that comes before the wait is kept, and dropping the sent request gives the response up.
The request leaves through the slot's codec, transforms and publish layers, and the same codec decodes the response.

Each request has an inbox of its own, and the first message on it is the response.
A request waits ten seconds, or the time the policy names with `Request.timeout(..)`.
[`.timeout(..)`](api:ruststream::runtime::PublishBuilder::timeout) on the message builder changes it for one request.
The time counts from the sending.
During a short disconnect the client reconnects, and the request keeps waiting until its time is over.
A response sent while the connection is down is lost, and the request then times out.

[`RequestError`](api:ruststream::runtime::RequestError) says which step failed:

| Variant | When |
|---|---|
| `NotSent` | the request did not encode, or the client did not take it: the broker had shut down, or the time ran out while the client was disconnected and its queue was full |
| `TimedOut` | no response came in time |
| `Failed` | nothing subscribes to the subject, reported as [`NatsError::Publish`](api:ruststream_nats::NatsError::Publish) as soon as the server says so, or the connection closed during the wait, [`NatsError::Closed`](api:ruststream_nats::NatsError::Closed) |
| `Decode` | the response does not read as the response type |

A request is Core NATS: it reaches a [responder](./responders.md) listening at that moment, and nothing stores it.
The core's [Requester](https://powersemmi.github.io/ruststream/latest/components/subscribers/publishing/publishers/request-reply/) page covers response codecs and requests with several responses.
`ruststream::RequestReply`, the one-call `request` of 0.8.0, is deprecated and goes in 0.9: `Requester` on a slot bound to `Request` replaces it.

## Example

The handler requests from the price service the price of an order's item, then publishes the priced order through the same slot.
An order with no price sends its request again after 30 seconds, held by the stream, and on its fifth delivery it goes to `dead.orders`.
A response that is not a quote drops the order.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_request_reply.rs#request"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_request_reply.rs#request"
```

</TabItem>
</Tabs>

The mount binds `Request` with a two-second timeout to the slot.
The price service runs in the same app here, and the core's [`ToRequester`](api:ruststream::runtime::ToRequester) transform sends each of its replies to the inbox of the request.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_request_reply.rs#app"
```

</TabItem>
</Tabs>
