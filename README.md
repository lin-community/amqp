# amqp

English | [简体中文](README.zh-CN.md)

Pure-Lin AMQP 0-9-1 (RabbitMQ) wire protocol codec and plaintext/TLS 1.3 client for the [Lin](https://github.com/linlang-dev/lin) programming language.

## Features

- **100% Pure Lin (`[pure]`)**: Built on Lin's standard library (`std.net` and `lin-community/tls`, gated behind `@file:When(BuildTarget.HAS_NET)`). No C/librabbitmq FFI required.
- **Target-Independent AMQP 0-9-1 Binary Codec** (`src/codec.lin`, `src/methods.lin`, `src/config.lin`, `src/error.lin`):
  - Protocol header (`AMQP\x00\x00\x09\x01`), wire framing (`Method=1`, `Header=2`, `Body=3`, `Heartbeat=8`) with strict `0xCE` frame-end marker validation, bounded frame decoding/encoding (`DEFAULT_FRAME_MAX` 131072 default, `MIN_FRAME_MAX` 4096, `MAX_FRAME_MAX` 16 MiB hard cap; oversized declared frames fail fast before buffering), zero-allocation `EncodePublishBytesInto` and `DecodeFrameSpanWithMax` (`FrameSpan`), and multi-frame body splitting / reassembly respecting negotiated `frameMax`.
  - `ShortString`, `LongString`, `FieldValue` (`Bool`, `I8`/`I16`/`I32`/`I64`, `U8`/`U16`/`U32`, `F32`/`F64`, `LongString`, `ByteArray`, `Decimal`, `FieldArray`, `Timestamp`, nested `FieldTable`, `Void`) and ordered `FieldTable` codec (RabbitMQ / AMQP 0-9-1 errata type tags).
  - Full `BasicProperties` 16-bit presence bitmask codec (`contentType`, `contentEncoding`, `headers`, `deliveryMode`, `priority`, `correlationId`, `replyTo`, `expiration`, `messageId`, `timestamp`, `msgType`, `userId`, `appId`, `clusterId`).
  - Complete method codecs for `Connection.*`, `Channel.*`, `Exchange.*`, `Queue.*`, `Basic.*`, and RabbitMQ `Confirm.*` (`Confirm.Select` / `Confirm.SelectOk`) & `Basic.Nack`.
  - `AmqpConfig` and RFC 3986 / RabbitMQ URI parser (`ParseAmqpUrl("amqp://user:pass@host:5672/%2F?heartbeat=30")`); `amqps://` enables TLS 1.3 with default port `5671`.
- **Unified Plaintext / TLS 1.3 Transport** (`src/transport.lin`):
  - `Transport.Plain(net.TcpStream)` / `Transport.Tls(tls.TlsStream)` with zero-copy `std.net` v2 reads/writes (`ReadInto`, `io.WriteAll`, IPv4/IPv6 resolution, read-buffer head-offset compaction).
  - Default TLS verification against system roots (or a custom `rootCaPem` bundle) and the configured `serverName`/`host`; invalid certs, hostname mismatches, and plaintext downgrade attempts are rejected.
- **`smart-socket ^0.2.3` High-Performance Transport Adapter** (`src/smart_transport.lin`, `@file:When(BuildTarget.HAS_NET)`):
  - `AmqpProtocol(frameMax)` implementing `smart_socket.Protocol[Frame]` with direct zero-copy `ReadBuffer` header/`0xCE` probing and fail-fast `frameMax` validation.
  - Zero-copy `SharedBytes` single-frame, coalesced multi-frame `Basic.Publish`, and multi-session fan-out (`EncodeAmqpFrameShared`, `EncodeAmqpPublishShared`, `WriteAmqpShared`, `BroadcastAmqpShared`).
  - Idle AMQP heartbeat plugin (`AmqpHeartbeatPlugin`), bounded backpressure options (`SmartTransportOptions`), TLS 1.3 `CustomTransport` hooks (`WrapTlsCustomTransport`, `WithAmqpTlsServer`), and `SmartAmqpServer` / `SmartAmqpClient`.
- **High-Level `std.net` Client (`AmqpConn` & `AmqpChannel`, `src/client.lin`)**:
  - `AmqpConn`: `Connect`, `ConnectUrl`, `FromStream` (plaintext), `FromTransport` (plaintext or pre-negotiated TLS), `OpenChannel` (multi-channel multiplexing over one connection), `SendHeartbeat` (plus automatic heartbeat replies), `Close`.
  - `AmqpChannel`: `ExchangeDeclare`, `ExchangeDelete`, `QueueDeclare`, `QueueBind`, `QueueUnbind`, `QueuePurge`, `QueueDelete`, `Qos`, `ConfirmSelect`, `Publish` (with automatic publisher confirm wait when enabled), `PublishAsync`, `WaitForConfirm`, `BasicGet`, `BasicConsume`, `BasicCancel`, `NextDelivery`, `Ack`, `Nack`, `Reject`, `TakeReturnedMessages`, `Close`.

## Installation

```toml
[dependencies]
"lin-community/amqp" = "0.1.10"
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

### TLS 1.3 (`amqps://`)

Connections use TLS 1.3 with certificate-chain and hostname verification enabled by default. You can also configure it explicitly with a custom CA bundle (for private/internal deployments):

```lin
import amqp

fun ConnectTls() -> Unit ! amqp.AmqpError {
	// amqps:// enables TLS and defaults to port 5671.
	let conn = try amqp.AmqpConn.ConnectUrl("amqps://guest:guest@broker.example.com/%2F")

	// Or with an explicit CA PEM and SNI/server name:
	var cfg = amqp.AmqpConfig.New("broker.internal", 5671, "guest", "guest", "/")
	cfg = cfg.WithTls(pemBundle, "broker.internal")
	let conn2 = try amqp.AmqpConn.Connect(cfg)
	_ = conn
	defer { _ = conn2.Close() }
	.Ok(.())
}
```

## Benchmarks

Measured with `lin bench . --samples 5 --time 200ms` on Apple M6 (`aarch64-macos`, `Lin 0.22.0-rc.1`), comparing `0.1.9` baseline against `0.1.10` (zero-pin big-endian reads in `codec.lin`, direct `ReadableSlice` payload copy in `AmqpProtocol`, and zero-alloc `EncodePublishBytesInto` / `DecodeFrameSpanWithMax`):

| Benchmark | `0.1.9` Median | `0.1.10` Median | Throughput (`0.1.10`) | Allocs (`0.1.10`) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| `BenchPublishEncodeDecode1KB/encode_publish_1kb` | `1.6 us` | `1.5 us` | `637.8 MB/s` | `1.3 KB / 2` | `1.07×` |
| `BenchPublishEncodeDecode1KB/encode_publish_into_1kb` (zero-alloc) | `1.6 us`* | `1.2 us` | `826.0 MB/s` | `0 B / 0` | `1.33×` |
| `BenchPublishEncodeDecode1KB/decode_publish_1kb` | `1.2 us` | `956.1 ns` | `1.13 GB/s` | `1.3 KB / 6` | `1.26×` |
| `BenchPublishEncodeDecode1KB/decode_publish_spans_1kb` (zero-alloc) | `1.2 us`* | `158.7 ns` | `6.81 GB/s` | `0 B / 0` | `7.56×` |
| `BenchMethodAndFieldTableCodec/decode_queue_declare` | `3.4 us` | `2.8 us` | `49.7 MB/s` | `958 B / 19` | `1.21×` |
| `BenchAmqpFieldTableEncodeDecode` | `3.9 us` | `3.6 us` | `17.2 MB/s` | `1.0 KB / 16` | `1.08×` |
| `BenchSmartAmqpReadBufferDecodeAndSharedBytes/readbuffer_decode` | `390.3 ns` | `372.7 ns` | `112.6 MB/s` | `96 B / 2` | `1.05×` |

*\*Compared against the `0.1.9` allocating baseline over the identical 1 KiB publish message.*

## Testing

Default `lin test` runs 100% offline (unit tests + in-process loopback plaintext/TLS mock AMQP 0-9-1 broker):

```bash
lin fmt --check
lin check --deny-warnings
lin test --no-cache
lin test --no-cache --race
```

Benchmarks:

```bash
lin bench . --samples 5 --time 200ms
```

To run the optional live RabbitMQ integration test against a local broker (e.g. `docker run --rm -p 5672:5672 rabbitmq:4-alpine`):

```bash
LIN_AMQP_TEST_URL="amqp://guest:guest@127.0.0.1:5672/%2F" lin test --no-cache -v
```

## Known Limitations

- **Shared `bytes` helper migration (AMQP-5)**: `lin-community/bytes` is not yet published to the package registry, and this pure-Lin package must not carry a path dependency. The small internal byte/string helpers (`BytesToString`/`StringToBytes`/`BytesEqual`/`SliceBytes`/`PushBytes`) therefore remain local for now and are documented to switch to the registry `bytes` package after its release.
- **Frame size cap**: inbound frames are validated against the negotiated `frameMax` (normalized to `[MIN_FRAME_MAX, MAX_FRAME_MAX]`, with `0` mapping to `DEFAULT_FRAME_MAX`). A peer declaring a frame larger than that is rejected with an `AmqpError.Protocol` error before the payload is buffered or allocated.
- **No active heartbeat timer**: incoming broker heartbeats receive automatic replies and `SendHeartbeat` can be called manually, but no background timer sends heartbeats during idle periods.
- **Unbounded inbound body size**: individual frames are bounded by `frameMax`, but reassembled inbound message bodies have no configurable size limit.
- **TLS timeouts**: read/write timeouts are configured on the underlying socket before the TLS 1.3 handshake; `Transport.SetTimeoutMs` only mutates live plaintext sockets.

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
