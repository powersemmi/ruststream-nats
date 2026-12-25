---
sidebar_position: 7
description: "Send another service a request over NATS and wait for its response, respond on the request inbox, handle timeouts and no responders, and scale responders."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Request-reply

This guide sends another service a request over NATS and waits for its response, responds to requests on their inbox, handles a request that gets no response, and scales the responding side.

NATS correlates a response with its request itself.
A request carries an inbox, a subject unique to it, and the response is published to that inbox.

The example is two services in one app.
The orders service sends the pricing service a request for the price of each order, and the pricing service responds.

## The responder

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

A request arrives with its inbox in the `reply-to` header, and `ctx.headers().reply_to()` reads it.
`quote` publishes the price through its `Responses` slot with [`to(inbox)`](../components/request-reply/responders.md), because the destination is known only per request.
`Price` therefore declares no subject of its own.
An item without a price gets no response, and the requester's timeout ends the wait.

The responder reads `prices.quote` in the queue group `pricing`.
Each replica of the pricing service joins the group, and each request goes to one of them.
Any NATS responder can respond to the same request, for example `nats reply prices.quote '{"sku":"book","cents":1250}'` from the command line.

## The requester

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#requester"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#requester"
```

</TabItem>
</Tabs>

`price_order` reads new orders from a stream and sends a request for each price to `prices.quote`.
The `Pricing` slot is bounded `Out<impl Requester, _>`: the body says it [sends requests](../components/request-reply/index.md) and names no broker.
The app pairs the slot with the `Request` policy, and `Request.timeout(..)` gives each request two seconds.
`PriceRequest` names its subject and its response, `Price`.
`pricing.message(&request).request().response().await` encodes the request and decodes the response with the slot's codec.
Each request has an inbox of its own, so a response reaches the request it belongs to.
The order's reply, `Priced`, goes out once the price is known.

A request without a price ends in a [`RequestError`](api:ruststream::runtime::RequestError).
When no subscription reads the subject, the server says "no responders" at once, and the request fails with `Failed`.
When a responder exists but stays silent, the request fails with `TimedOut` after its time.
A connection that closes fails the request too, and during a short disconnect the client reconnects while the request keeps waiting until its time is over.
A response sent while the connection is down is lost, and the request then times out.
In each of these cases the order waits 30 seconds on the stream and sends its request again.
An order still without a price on its fifth delivery goes to `dead.orders`.
A [stream over `dead.*`](./retries.md) keeps it until someone reads it.
A response that does not read as a `Price` is `Decode`, and the order is dropped.

## The app

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#app"
```

</TabItem>
</Tabs>

The `Responses` slot takes the plain `Publish` policy, and the `Pricing` slot takes `Request`.
A startup hook sends a request the same way, with `b.after_startup(Request, ..)` and `.message(..).request()` on the publisher it is handed.

The tests in the example file run both halves in one app in process.
The in-process NATS routes a request to the app's own responder, says "no responders" when no subscription reads the subject, and times a silent responder out.
