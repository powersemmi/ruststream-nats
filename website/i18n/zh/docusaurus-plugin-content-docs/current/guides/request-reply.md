---
title: 请求-应答
sidebar_position: 7
description: "通过 NATS 向另一个服务发出请求并等待应答，在请求的 inbox 上应答，处理超时和 no responders，并扩展响应方。"
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 请求-应答

本指南通过 NATS 向另一个服务发出请求并等待应答，在请求的 inbox 上应答，处理无人应答的请求，并扩展应答一方。

NATS 自己把应答与请求对应起来。
请求带有一个 inbox，即它专属的 subject，应答就发布到这个 inbox。

示例是同一个应用中的两个服务。
订单服务为每个订单向定价服务请求价格，定价服务给出应答。

## 响应方 {/* #the-responder */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

请求到达时，它的 inbox 在 `reply-to` 消息头里，`ctx.headers().reply_to()` 读取它。
`quote` 用 [`to(inbox)`](../components/request-reply/responders.md) 通过它的 `Responses` 槽位发布价格，因为目的地要到每个请求时才知道。
因此 `Price` 不声明自己的 subject。
没有价格的商品得不到应答，请求方的超时结束等待。

响应方在队列组 `pricing` 中读取 `prices.quote`。
定价服务的每个副本都加入这个组，每个请求交给其中一个副本。
任何 NATS 响应方都能应答同一个请求，比如在命令行中运行 `nats reply prices.quote '{"sku":"book","cents":1250}'`。

## 请求方 {/* #the-requester */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#requester"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#requester"
```

</TabItem>
</Tabs>

`price_order` 从一个流读取新订单，并为每个订单的价格向 `prices.quote` 发出请求。
`Pricing` 槽位的约束是 `Out<impl Requester, _>`：主体说明它会[发出请求](../components/request-reply/index.md)，但不指名任何 Broker。
应用把这个槽位与 `Request` 策略配对，`Request.timeout(..)` 给每个请求两秒。
`PriceRequest` 声明了自己的 subject 和应答类型 `Price`。
`pricing.message(&request).request().response().await` 用槽位的编解码器编码请求、解码应答。
每个请求都有自己的 inbox，所以应答只会回到它所属的请求。
价格确定后，订单的回复 `Priced` 随即发出。

拿不到价格的请求以 [`RequestError`](api:ruststream::runtime::RequestError) 结束。
没有任何订阅读取该 subject 时，服务器立即报告 "no responders"，请求以 `Failed` 失败。
响应方存在却一直沉默时，请求在时限到达后以 `TimedOut` 失败。
连接关闭同样使请求失败；短暂断线时客户端会重新连接，请求继续等待，直到时限用完。
连接中断期间发出的响应会丢失，请求随后超时。
以上情况下，订单都在流上等待 30 秒，然后重新发出请求。
到第五次投递时仍没有价格的订单会转入 `dead.orders`。
[覆盖 `dead.*` 的流](./retries.md)会保存它，直到有人读取。
无法读成 `Price` 的应答是 `Decode`，订单被丢弃。

## 应用 {/* #the-app */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#app"
```

</TabItem>
</Tabs>

`Responses` 槽位使用普通的 `Publish` 策略，`Pricing` 槽位使用 `Request`。
启动钩子以同样的方式发出请求：调用 `b.after_startup(Request, ..)`，在交给它的发布者上调用 `.message(..).request()`。

示例文件中的测试在进程内的一个应用中运行这两部分。
进程内 NATS 把请求路由到应用自己的响应方，在没有订阅读取该 subject 时应答 "no responders"，并让沉默的响应方超时。
