---
title: Запрос и ответ
sidebar_position: 7
description: "Запрос к другому сервису через NATS с ожиданием ответа, ответы на запросы в их инбокс, тайм-ауты и «no responders», масштабирование отвечающей стороны."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Запрос и ответ

Это руководство отправляет запрос другому сервису через NATS и ждёт ответа, отвечает на запросы в их инбокс, обрабатывает запрос, на который никто не отвечает, и масштабирует отвечающую сторону.

NATS сам сопоставляет ответ с запросом.
Запрос содержит инбокс, уникальный для него субъект, и ответ публикуется в этот инбокс.

Пример - два сервиса в одном приложении.
Сервис заказов запрашивает у сервиса цен цену каждого заказа, а сервис цен отвечает.

## Отвечающая сторона

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

Запрос приходит с инбоксом в заголовке `reply-to`, и `ctx.headers().reply_to()` читает его.
`quote` публикует цену через свой слот `Responses` с [`to(inbox)`](../components/request-reply/responders.md), потому что адрес известен только для каждого запроса отдельно.
Поэтому `Price` не объявляет собственного субъекта.
На товар без цены ответа нет, и ожидание запрашивающей стороны заканчивается по тайм-ауту.

Отвечающая сторона читает `prices.quote` в очереди `pricing`.
Каждая реплика сервиса цен входит в очередь, и каждый запрос достаётся одной из них.
На тот же запрос ответит любая отвечающая сторона NATS, например `nats reply prices.quote '{"sku":"book","cents":1250}'` из командной строки.

## Запрашивающая сторона

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#requester"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#requester"
```

</TabItem>
</Tabs>

`price_order` читает новые заказы из стрима и отправляет запрос цены каждого в `prices.quote`.
Слот `Pricing` ограничен типом `Out<impl Requester, _>`: тело обработчика заявляет, что оно [отправляет запросы](../components/request-reply/index.md), и не называет брокер.
Приложение связывает слот с политикой `Request`, а `Request.timeout(..)` отводит каждому запросу две секунды.
`PriceRequest` называет свой субъект и тип ответа, `Price`.
`pricing.message(&request).request().response().await` кодирует запрос и декодирует ответ кодеком слота.
У каждого запроса свой инбокс, поэтому ответ попадает именно к своему запросу.
Ответ на заказ, `Priced`, уходит, как только цена известна.

Запрос, не получивший цены, заканчивается ошибкой [`RequestError`](api:ruststream::runtime::RequestError).
Если субъект не читает ни одна подписка, сервер сразу сообщает «no responders», и запрос завершается вариантом `Failed`.
Если отвечающая сторона есть, но молчит, запрос по истечении своего времени завершается вариантом `TimedOut`.
Закрывшееся соединение тоже завершает запрос ошибкой, а при коротком разрыве связи клиент переподключается, и запрос ждёт, пока не выйдет его время.
Ответ, отправленный, пока соединения нет, теряется, и запрос завершается по таймауту.
Во всех этих случаях заказ ждёт в стриме 30 секунд и отправляет запрос снова.
Если цены нет и на пятой доставке, заказ уходит в `dead.orders`.
Там его до прочтения хранит [стрим над `dead.*`](./retries.md).
Ответ, который не читается как `Price`, даёт `Decode`, и заказ отбрасывается.

## Приложение

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#app"
```

</TabItem>
</Tabs>

Слот `Responses` принимает обычную политику `Publish`, а слот `Pricing` - политику `Request`.
Хук запуска отправляет запрос так же: через `b.after_startup(Request, ..)` и `.message(..).request()` на издателе, который он получает.

Тесты в файле примера запускают обе стороны в одном приложении внутри процесса.
NATS внутри процесса направляет запрос отвечающей стороне самого приложения, отвечает «no responders», если субъект не читает ни одна подписка, и завершает по тайм-ауту запрос к молчащей отвечающей стороне.
