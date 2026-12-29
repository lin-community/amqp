# amqp

[English](README.md) | 简体中文

面向 [Lin](https://github.com/linlang-dev/lin) 编程语言的纯 Lin AMQP 0-9-1（RabbitMQ）协议编解码器与明文/TLS 1.3 客户端。

## 功能特性

- **100% 纯 Lin（`[pure]`）**：基于 Lin 标准库（`std.net` 与 `lin-community/tls`，通过 `@file:When(BuildTarget.HAS_NET)` 条件编译）。无需 C 或 librabbitmq FFI 依赖。
- **目标无关的 AMQP 0-9-1 二进制编解码器**（`src/codec.lin`、`src/methods.lin`、`src/config.lin`、`src/error.lin`）：
  - 协议头（`AMQP\x00\x00\x09\x01`）、线缆帧格式（`Method=1`、`Header=2`、`Body=3`、`Heartbeat=8`），严格校验 `0xCE` 帧尾标记，提供有界帧编解码（默认 `DEFAULT_FRAME_MAX` 131072、`MIN_FRAME_MAX` 4096、`MAX_FRAME_MAX` 16 MiB 硬上限；超限帧在缓冲前快速失败）、零分配 `EncodePublishBytesInto` 与 `DecodeFrameSpanWithMax`（`FrameSpan`），并按协商的 `frameMax` 执行多帧消息体拆分与重组。
  - `ShortString`、`LongString`、`FieldValue`（`Bool`、`I8`/`I16`/`I32`/`I64`、`U8`/`U16`/`U32`、`F32`/`F64`、`LongString`、`ByteArray`、`Decimal`、`FieldArray`、`Timestamp`、嵌套 `FieldTable`、`Void`）与有序 `FieldTable` 编解码（兼容 RabbitMQ / AMQP 0-9-1 勘误类型标签）。
  - 完整的 `BasicProperties` 16 位存在位掩码编解码（`contentType`、`contentEncoding`、`headers`、`deliveryMode`、`priority`、`correlationId`、`replyTo`、`expiration`、`messageId`、`timestamp`、`msgType`、`userId`、`appId`、`clusterId`）。
  - 完整覆盖 `Connection.*`、`Channel.*`、`Exchange.*`、`Queue.*`、`Basic.*` 以及 RabbitMQ `Confirm.*`（`Confirm.Select` / `Confirm.SelectOk`）与 `Basic.Nack` 方法编解码。
  - `AmqpConfig` 与 RFC 3986 / RabbitMQ URI 解析器（`ParseAmqpUrl("amqp://user:pass@host:5672/%2F?heartbeat=30")`）；`amqps://` 启用 TLS 1.3 并默认使用端口 `5671`。
- **统一的明文 / TLS 1.3 传输层**（`src/transport.lin`）：
  - `Transport.Plain(net.TcpStream)` / `Transport.Tls(tls.TlsStream)`，基于 `std.net` 零拷贝读写（`ReadInto`、`io.WriteAll`、IPv4/IPv6 解析及读缓冲区头偏移压缩）。
  - 默认使用系统根证书（或自定义 `rootCaPem` 证书包）与配置的 `serverName`/`host` 进行 TLS 校验；拒绝无效证书、主机名不匹配及明文降级尝试。
- **`smart-socket ^0.2.3` 高性能传输适配器**（`src/smart_transport.lin`，`@file:When(BuildTarget.HAS_NET)`）：
  - `AmqpProtocol(frameMax)` 实现 `smart_socket.Protocol[Frame]`，基于 `ReadBuffer` 零拷贝探测 AMQP 帧头与 `0xCE` 帧尾并提前校验 `frameMax`。
  - 提供基于 `SharedBytes` 的零拷贝单帧、合并多帧 `Basic.Publish` 与多会话广播（`EncodeAmqpFrameShared`、`EncodeAmqpPublishShared`、`WriteAmqpShared`、`BroadcastAmqpShared`）。
  - 内置空闲 AMQP 心跳插件（`AmqpHeartbeatPlugin`）、有界背压配置（`SmartTransportOptions`）、TLS 1.3 `CustomTransport` 钩子（`WrapTlsCustomTransport`、`WithAmqpTlsServer`）及 `SmartAmqpServer` / `SmartAmqpClient`。
- **高层 `std.net` 客户端（`AmqpConn` 与 `AmqpChannel`，`src/client.lin`）**：
  - `AmqpConn`：`Connect`、`ConnectUrl`、`FromStream`（明文）、`FromTransport`（明文或预协商 TLS）、`OpenChannel`（单连接多信道复用）、`SendHeartbeat`（以及自动心跳回复）、`Close`。
  - `AmqpChannel`：`ExchangeDeclare`、`ExchangeDelete`、`QueueDeclare`、`QueueBind`、`QueueUnbind`、`QueuePurge`、`QueueDelete`、`Qos`、`ConfirmSelect`、`Publish`（启用时自动等待发布确认）、`PublishAsync`、`WaitForConfirm`、`BasicGet`、`BasicConsume`、`BasicCancel`、`NextDelivery`、`Ack`、`Nack`、`Reject`、`TakeReturnedMessages`、`Close`。

## 安装

使用 Lin 包管理器添加依赖并拉取：

```bash
lin add lin-community/amqp
lin fetch
```

## 快速开始

```lin
import amqp

fun Run() -> Unit ! amqp.AmqpError {
	let conn = try amqp.AmqpConn.ConnectUrl("amqp://guest:guest@127.0.0.1:5672/%2F")
	defer { _ = conn.Close() }

	let ch = try conn.OpenChannel()
	defer { _ = ch.Close() }

	// 声明拓扑并启用 RabbitMQ 发布确认
	try ch.ExchangeDeclare("orders.events", "topic", true, false, false, false, amqp.FieldTable.New())
	_ = try ch.QueueDeclare("orders.worker", true, false, false, false, amqp.FieldTable.New())
	try ch.QueueBind("orders.worker", "orders.events", "order.#", amqp.FieldTable.New())
	try ch.Qos(10 as U16, 0 as U32, false)
	try ch.ConfirmSelect()

	// 带自定义属性与嵌套头发布消息（自动等待服务端确认）
	var headers = amqp.FieldTable.New()
	headers.Set("x-source", .LongString("checkout-api"))
	headers.Set("x-version", .I32(1 as I32))

	let props = amqp.BasicProperties.Empty()
		.WithContentType("application/json")
		.WithDeliveryMode(amqp.DELIVERY_MODE_PERSISTENT)
		.WithMessageId("ord-42")
		.WithHeaders(headers)

	try ch.Publish("orders.events", "order.created", true, false, props, amqp.StringToBytes("{\"id\":42}"))

	// 消费并确认消息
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

### TLS 1.3（`amqps://`）

连接默认启用 TLS 1.3 证书链与主机名校验。也可以显式传入自定义 CA 证书包（用于私有或内部部署）：

```lin
import amqp

fun ConnectTls() -> Unit ! amqp.AmqpError {
	// amqps:// 启用 TLS 并默认使用端口 5671。
	let conn = try amqp.AmqpConn.ConnectUrl("amqps://guest:guest@broker.example.com/%2F")

	// 或显式指定 CA PEM 与 SNI/服务器名称：
	var cfg = amqp.AmqpConfig.New("broker.internal", 5671, "guest", "guest", "/")
	cfg = cfg.WithTls(pemBundle, "broker.internal")
	let conn2 = try amqp.AmqpConn.Connect(cfg)
	_ = conn
	defer { _ = conn2.Close() }
	.Ok(.())
}
```

## 性能基准（Benchmarks）

在 Apple M6（`aarch64-macos`，`Lin 0.22.0-rc.1`）下使用 `lin bench . --samples 5 --time 200ms` 实测，对比 `0.1.9` 基线与 `0.1.10`（`codec.lin` 无 GC pin 大端读取、`AmqpProtocol` 直接切片拷贝与零分配 `EncodePublishBytesInto` / `DecodeFrameSpanWithMax`）：

| 基准项 | `0.1.9` 中位数 | `0.1.10` 中位数 | `0.1.10` 吞吐 | `0.1.10` 分配 | 加速比 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `BenchPublishEncodeDecode1KB/encode_publish_1kb` | `1.6 us` | `1.5 us` | `637.8 MB/s` | `1.3 KB / 2` | `1.07×` |
| `BenchPublishEncodeDecode1KB/encode_publish_into_1kb`（零分配） | `1.6 us`* | `1.2 us` | `826.0 MB/s` | `0 B / 0` | `1.33×` |
| `BenchPublishEncodeDecode1KB/decode_publish_1kb` | `1.2 us` | `956.1 ns` | `1.13 GB/s` | `1.3 KB / 6` | `1.26×` |
| `BenchPublishEncodeDecode1KB/decode_publish_spans_1kb`（零分配） | `1.2 us`* | `158.7 ns` | `6.81 GB/s` | `0 B / 0` | `7.56×` |
| `BenchMethodAndFieldTableCodec/decode_queue_declare` | `3.4 us` | `2.8 us` | `49.7 MB/s` | `958 B / 19` | `1.21×` |
| `BenchAmqpFieldTableEncodeDecode` | `3.9 us` | `3.6 us` | `17.2 MB/s` | `1.0 KB / 16` | `1.08×` |
| `BenchSmartAmqpReadBufferDecodeAndSharedBytes/readbuffer_decode` | `390.3 ns` | `372.7 ns` | `112.6 MB/s` | `96 B / 2` | `1.05×` |

*\*与 `0.1.9` 同 1 KiB 发布消息的分配式基线对比。*

## 测试

默认 `lin test` 完全离线运行（包含单元测试与进程内环回明文/TLS 模拟 AMQP 0-9-1 Broker）：

```bash
lin fmt --check
lin check --deny-warnings
lin test --no-cache
lin test --no-cache --race
```

基准测试：

```bash
lin bench . --samples 5 --time 200ms
```

如需针对本地真实 RabbitMQ Broker 运行可选集成测试（例如 `docker run --rm -p 5672:5672 rabbitmq:4-alpine`）：

```bash
LIN_AMQP_TEST_URL="amqp://guest:guest@127.0.0.1:5672/%2F" lin test --no-cache -v
```

## 已知限制

- **共享 `bytes` 辅助函数迁移（AMQP-5）**：`lin-community/bytes` 尚未上架包索引，且本纯 Lin 包不可携带 path 依赖，因此小规模内部字节/字符串辅助函数（`BytesToString`/`StringToBytes`/`BytesEqual`/`SliceBytes`/`PushBytes`）暂时保留在包内，待 `bytes` 正式发布后切换。
- **帧大小上限**：入站帧按协商的 `frameMax` 校验（归一化至 `[MIN_FRAME_MAX, MAX_FRAME_MAX]`，`0` 映射为 `DEFAULT_FRAME_MAX`）。若对端声明超过上限的帧，将在缓冲或分配载荷前返回 `AmqpError.Protocol` 错误。
- **无主动心跳定时器**：入站 Broker 心跳会自动回复，也可手动调用 `SendHeartbeat`，但暂未提供空闲期间自动发送心跳的后台定时器。
- **入站消息体大小无独立上限**：单个帧受 `frameMax` 约束，但重组后的入站消息体暂不支持可配置的大小上限。
- **TLS 超时设置**：读写超时在 TLS 1.3 握手前的底层套接字上配置；`Transport.SetTimeoutMs` 仅对活动明文套接字生效。

## 许可证

基于 Apache License 2.0 许可协议开源。详见 [LICENSE](LICENSE)。
