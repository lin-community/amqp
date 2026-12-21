# amqp

Pure-Lin AMQP 0-9-1 (RabbitMQ) wire protocol codec and TCP client for the [Lin](https://github.com/linlang-dev/lin) programming language.

## Features

- **100% Pure Lin (`[pure]`) & Zero External Dependencies**: Built strictly on Lin's standard library (`std.net` gated behind `@file:When(BuildTarget.HAS_NET)`). No C/librabbitmq FFI required.
- **Target-Independent AMQP 0-9-1 Binary Codec** (`src/codec.lin`, `src/methods.lin`, `src/config.lin`, `src/error.lin`):
  - Protocol header (`AMQP\x00\x00\x09\x01`), wire framing (`Method=1`, `Header=2`, `Body=3`, `Heartbeat=8`) with strict `0xCE` frame-end marker validation, bounded frame decoding/encoding (`DEFAULT_FRAME_MAX` 131072 default, `MIN_FRAME_MAX` 4096, `MAX_FRAME_MAX` 16 MiB hard cap; oversized declared frames fail fast before buffering), and multi-frame body splitting / reassembly respecting negotiated `frameMax`.
  - `ShortString`, `LongString`, `FieldValue` (`Bool`, `I8`/`I16`/`I32`/`I64`, `U8`/`U16`/`U32`, `F32`/`F64`, `LongString`, `ByteArray`, `Decimal`, `FieldArray`, `Timestamp`, nested `FieldTable`, `Void`) and ordered `FieldTable` codec (RabbitMQ / AMQP 0-9-1 errata type tags).
  - Full `BasicProperties` 16-bit presence bitmask codec (`contentType`, `contentEncoding`, `headers`, `deliveryMode`, `priority`, `correlationId`, `replyTo`, `expiration`, `messageId`, `timestamp`, `msgType`, `userId`, `appId`, `clusterId`).
  - Complete method codecs for `Connection.*`, `Channel.*`, `Exchange.*`, `Queue.*`, `Basic.*`, and RabbitMQ `Confirm.*` (`Confirm.Select` / `Confirm.SelectOk`) & `Basic.Nack`.
  - `AmqpConfig` and RFC 3986 / RabbitMQ URI parser (`ParseAmqpUrl("amqp://user:pass@host:5672/%2F?heartbeat=30")`).
- **High-Level `std.net` Client (`AmqpConn` & `AmqpChannel`, `src/client.lin`)**:
  - `AmqpConn`: `Connect`, `ConnectUrl`, `FromStream`, `OpenChannel` (multi-channel multiplexing over one TCP connection), `SendHeartbeat` (plus automatic heartbeat replies), `Close`.
  - `AmqpChannel`: `ExchangeDeclare`, `ExchangeDelete`, `QueueDeclare`, `QueueBind`, `QueueUnbind`, `QueuePurge`, `QueueDelete`, `Qos`, `ConfirmSelect`, `Publish` (with automatic publisher confirm wait when enabled), `PublishAsync`, `WaitForConfirm`, `BasicGet`, `BasicConsume`, `BasicCancel`, `NextDelivery`, `Ack`, `Nack`, `Reject`, `TakeReturnedMessages`, `Close`.

## Installation

```toml
[dependencies]
"lin-community/amqp" = "0.1.0"
```

```bash
lin fetch
```

## Quick Start

```lin
import amqp

fun Run() -> Unit ! amqp.AmqpError {
	let conn = try amqp.AmqpConn.ConnectUrl("amqp://guest:guest@127.0.0.1:5672/%2F")
	defer { _ = conn.Close() }

	let ch = try conn.OpenChannel()
	defer { _ = ch.Close() }

	// Declare topology and enable RabbitMQ publisher confirms
	try ch.ExchangeDeclare("orders.events", "topic", true, false, false, false, amqp.FieldTable.New())
	_ = try ch.QueueDeclare("orders.worker", true, false, false, false, amqp.FieldTable.New())
	try ch.QueueBind("orders.worker", "orders.events", "order.#", amqp.FieldTable.New())
	try ch.Qos(10 as U16, 0 as U32, false)
	try ch.ConfirmSelect()

	// Publish with custom properties and nested headers (automatically waits for broker confirm)
	var headers = amqp.FieldTable.New()
	headers.Set("x-source", .LongString("checkout-api"))
	headers.Set("x-version", .I32(1 as I32))

	let props = amqp.BasicProperties.Empty()
		.WithContentType("application/json")
		.WithDeliveryMode(amqp.DELIVERY_MODE_PERSISTENT)
		.WithMessageId("ord-42")
		.WithHeaders(headers)

	try ch.Publish("orders.events", "order.created", true, false, props, amqp.StringToBytes("{\"id\":42}"))

	// Consume and acknowledge
	let ctag = try ch.BasicConsume("orders.worker", "", false, false, false, amqp.FieldTable.New())
	let msg = try ch.NextDelivery()
	Println("Received [" + msg.routingKey + "]: " + msg.BodyString())
	try ch.Ack(msg.deliveryTag, false)
	_ = try ch.BasicCancel(ctag)
	.Ok(.())
}

pub fun Main() -> I64 {
	match Run() {
		.Ok(_) => 0
		.Err(e) => {
			Println(e.ToString())
			1
		}
	}
}
```

## Testing

Default `lin test` runs 100% offline (unit tests + in-process loopback mock AMQP 0-9-1 broker):

```bash
lin fmt --check
lin check --deny-warnings
lin test --no-cache
```

To run the optional live RabbitMQ integration test against a local broker (e.g. `docker run --rm -p 5672:5672 rabbitmq:4-alpine`):

```bash
LIN_AMQP_TEST_URL="amqp://guest:guest@127.0.0.1:5672/%2F" lin test --no-cache -v
```

## Known Limitations

- **Connect timeout**: `std.net.TcpStream.Connect` does not yet expose a connect-phase deadline; `AmqpConfig.connectTimeoutMs` is retained for forward compatibility while `readTimeoutMs` and `writeTimeoutMs` configure socket read and write timeouts.
- **Shared `bytes` helper migration (AMQP-5)**: `lin-community/bytes` is not yet published to the package registry, and this pure-Lin package must not carry a path dependency. The small internal byte/string helpers (`BytesToString`/`StringToBytes`/`BytesEqual`/`SliceBytes`/`PushBytes`) therefore remain local for now and are documented to switch to the registry `bytes` package after its release.
- **Frame size cap**: inbound frames are validated against the negotiated `frameMax` (normalized to `[MIN_FRAME_MAX, MAX_FRAME_MAX]`, with `0` mapping to `DEFAULT_FRAME_MAX`). A peer declaring a frame larger than that is rejected with an `AmqpError.Protocol` error before the payload is buffered or allocated.
- **No TLS**: connections are plaintext AMQP only; TLS / `amqps://` is not supported.
- **No active heartbeat timer**: incoming broker heartbeats receive automatic replies and `SendHeartbeat` can be called manually, but no background timer sends heartbeats during idle periods.
- **Unbounded inbound body size**: individual frames are bounded by `frameMax`, but reassembled inbound message bodies have no configurable size limit.

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
