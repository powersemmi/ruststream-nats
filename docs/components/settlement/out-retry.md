---
sidebar_position: 7
title: out_retry
description: "A pattern names no subject of its own, so out_retry(Publish).to(subject) says where its delayed copies go; without it the app refuses to start."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# out_retry

A pattern names no subject of its own, so [`out_retry(Publish).to(subject)`](api:ruststream::runtime::RouterWith::out_retry) says where its delayed copies go; without it the app refuses to start.

A [`CoreWildcard`](../subscriptions/core-wildcard.md) reads every subject its pattern matches, and a copy has to go to one of them.
This crate does not take the pattern itself as a destination, so the mount site names the subject.
A registration over a pattern that names no subject fails the start with an error naming the subscription.
The service reports the gap at startup instead of losing every delayed message once it runs.
`out_retry` binds the [`Retry`](api:ruststream::runtime::Retry) slot, the one the framework publishes its copies through, to a policy; `Publish` is plain Core NATS.
`.to(subject)` names the subject; a publish transform that declares `Names` can choose one per delivery instead.
A subject the pattern matches brings the copy back to the same handler.
The [dead-letter subject](./dead-letters.md) stays outside the pattern, or the spent message comes back too.
A [`CoreSubject`](../subscriptions/core-subject.md) names its own destination, so it needs no `out_retry`; on it the slot changes the policy or adds a transform.
`out_retry` belongs to Core subscriptions: a [`JetStreamSubject`](../subscriptions/jetstream-subject.md) mount does not compile with it, because the server redelivers and the crate publishes the dead letter.

## Example

Entries of every region are audited again a minute later through `audits.retry`, which the pattern reads.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/nats_settlement_out_retry.rs#out_retry"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/nats_settlement_out_retry.rs#out_retry"
```

</TabItem>
</Tabs>
