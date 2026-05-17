# BitMQ 测试报告

## 项目概述

BitMQ 是一个基于 C++ (muduo + protobuf) 实现的消息队列系统，配套 Python Flask Web 控制界面。Python 桥接层通过 TCP 与 C++ 服务端通信，使用 muduo ProtobufCodec 协议格式。

- **C++ 服务端**：`mqserver/`，端口 8086
- **Python 桥接层**：`mq_web_control/`，提供 HTTP API（Flask）
- **前端界面**：`mq_web_control/templates/index.html`
- **测试脚本**：`tests/integration_test.py`、`tests/stress_test.py`

---

## 一、架构说明

```
+-------------------+     HTTP/JSON     +-------------------+    TCP/Protobuf     +-------------------+
|   Web 前端         |  <------------->  |  Python 桥接服务   |  <--------------->  |  C++ MQ 服务器     |
|   (HTML/CSS/JS)   |    端口 5000      |  (Flask)          |    端口 8086       |  (muduo+protobuf)  |
+-------------------+                  +-------------------+                     +-------------------+
```

### muduo ProtobufCodec 协议帧格式

```
[4B totalLen BE][4B nameLen BE][typeName\0][protoData][4B adler32 checksum BE]
```

- `totalLen`：帧体总长度（大端）
- `nameLen`：类型名长度（含 \0，大端）
- `typeName`：protobuf 消息类型全名（如 `bitmq.basicConsumeResponse`）
- `protoData`：protobuf 序列化数据
- `checksum`：adler32 校验和，覆盖 `nameLen(4B) + nameBytes + protoBytes`

---

### Python 线程架构

| 角色 | 说明 |
|------|------|
| Flask 主线程 | 处理 HTTP 请求，每个请求可能由不同线程处理 |
| `mq_lock` / `consume_lock` | 保护每个 MqClient 实例不被并发写 |
| `_lock`（socket 锁） | 保护 TCP socket `sendall` 互斥 |
| `_recv_thread`（接收线程） | 每个 MqClient 一个独立接收线程，持续读取 TCP 数据并分发 |

双客户端设计：

- `mq_client_instance`（操作客户端）：用于 declareExchange / declareQueue / bind / publish / ack 等
- `consume_client`（消费客户端）：专用于 startConsume / 接收消费推送

---

## 二、Bug 修复

### Bug 1：dangling Buffer pointer（C++ 服务端）

**问题现象**：Web 界面发布消息后，消费端收不到 push 消息。服务端日志无报错，但 `basicConsumeResponse` 未到达客户端。

**问题原因**：`mq_channel.hpp` 中 `callback()` 和 `basicResponse()` 使用 `_codec->send(_conn, resp)` 发送消息。

```cpp
// 问题代码
_codec->send(_conn, resp);
```

`ProtobufCodec::send()` 内部调用 `TcpConnection::send(Buffer*)`，该重载从**非 IO 线程**调用时**不安全**——它捕获了 Buffer 内部 `buf->peek()` 的原始指针，而 Buffer 是栈对象，函数返回后指针悬空。

**修复方案**：改为先通过 `fillEmptyBuffer` 将 protobuf 消息序列化到栈上 Buffer，再用 `send(buf.toStringPiece())` 触发走 `send(const StringPiece&)` 路径，该重载内部会拷贝数据为 `std::string` 再跨线程投递。

```cpp
// 修复代码
muduo::net::Buffer buf;
ProtobufCodec::fillEmptyBuffer(&buf, resp);
_conn->send(buf.toStringPiece());
```

**涉及函数**：
- `Channel::callback()`（line 155-171）— 发送 `basicConsumeResponse` 推送消息
- `Channel::basicResponse()`（line 202-209）— 发送 `basicCommonResponse` 操作响应

### Bug 2：Proto3 HasField ValueError（Python 客户端）

**问题现象**：消费端接收线程意外退出，消息无法被前端获取。实际 `basicConsumeResponse` 已在 TCP 层面正确到达，但 Python 解码后崩溃。

**问题原因**：`mq_client.py` 的 `_handle_consume()` 中使用 `HasField()` 检测 proto3 的 string 字段：

```python
# 问题代码
"message_id": msg.properties.id if msg.properties.HasField("id") else "",
```

proto3 中 `HasField()` 只适用于 `optional` 字段和 message 字段，对 string、int32 等非消息字段调用会抛出 `ValueError: Can't test non-optional, non-submessage field for presence in proto3`。

由于该异常在 `_recv_loop` 的 `except Exception: break` 中被静默捕获，接收线程直接退出，客户端连接看似正常但实际已死亡。

**修复方案**：直接取值，proto3 对缺失的 string 字段默认返回空字符串。

```python
# 修复代码
"message_id": msg.properties.id,
"routing_key": msg.properties.routing_key,
```

---

## 三、集成测试

### 测试环境

- MQ 服务端：`mqserver`（C++，muduo）
- Python 客户端：`mq_client.py`
- 测试框架：Python 原生（无第三方 test runner）
- 运行方式：`python3 tests/integration_test.py [-v]`

### 测试覆盖

| # | 测试名称 | 覆盖内容 |
|---|----------|----------|
| 1 | 完整主链路 | 声明→绑定→发布→消费→ACK 全流程 |
| 2 | 先发布后订阅 | 验证 expireMessages 延迟投递机制 |
| 3 | 批量消息消费 | 20 条连续消息的收发完整性 |
| 4 | 幂等性重复声明 | 重复 declareExchange/declareQueue 不报错 |
| 5 | 删除后重建 | 交换机/队列删除后重新声明仍可正常使用 |
| 6 | FANOUT 广播 | Fanout 类型交换机消息分发到所有绑定队列 |
| 7 | TOPIC 通配符 | Topic 模式 `*.news` 通配符路由匹配 |
| 8 | DIRECT 精确匹配 | Direct 类型精确 routing_key 匹配 |
| 9 | 自动 vs 手动确认 | auto_ack 消息自动释放 vs manual 消息保留 |
| 10 | 消费连接自动恢复 | TCP 断开后重连 + 恢复消费订阅 |

### 测试结果

**首次运行**：20/22 通过，2 个失败（均在测试 10）

| 失败项 | 原因 |
|--------|------|
| `消费连接已断开` | `stop_consume()` 仅取消订阅，不关闭 TCP socket，`connected` 仍为 True |
| `恢复后消费成功：收到 0 条` | 服务端消费者已取消，`try_recover_consume` 因 `connected=True` 而直接返回，实际未恢复 |

**修复方案**：测试 10 改为模拟真实网络断开——直接关闭 socket 并设置 `_running=False`，保留 `_consume_*` 属性让 `try_recover_consume` 能执行完整重连流程。

**最终结果**：✅ 22/22 全部通过

```
=======================================================
MQ 服务器集成测试
时间: 2026-05-04 19:03:59
=======================================================

[测试 1] 完整主链路：声明 → 绑定 → 发布 → 消费 → ACK
  ✓ 收到消费推送
  ✓ 消息体正确
  ✓ message_id 匹配
  ✓ ACK 发送成功

[测试 2] 先发布后订阅（延迟投递）
  ✓ 延迟投递成功，收到 1 条消息

[测试 3] 批量消息消费
  ✓ 收到 20/20 条消息
  ✓ 所有消息内容正确

[测试 4] 幂等性：重复声明
  ✓ 重复声明交换机不报错
  ✓ 重复声明队列不报错

[测试 5] 删除后重建
  ✓ 删除成功
  ✓ 重建后发布消费正常

[测试 6] FANOUT 广播路由
  ✓ 队列1 收到 1 条
  ✓ 队列2 收到 1 条

[测试 7] TOPIC 通配符路由
  ✓ TOPIC 匹配 *.news 成功
  ✓ 消息体正确

[测试 8] DIRECT 精确匹配路由
  ✓ DIRECT 精确匹配发布消费成功

[测试 9] 自动确认 vs 手动确认
  ✓ 自动确认：收到消息
  ✓ 自动确认：消息已被移除（不重复投递）

[测试 10] 消费连接自动恢复
  ✓ 断开前消费正常
  ✓ 消费连接已断开
  ✓ try_recover_consume 返回 True
  ✓ 恢复后消费成功：收到 1 条

=======================================================
结果: 22 通过, 0 失败
=======================================================
```

---

## 四、压力测试

### 配置参数

- `--verbose`：详细日志输出
- `--quick`：快速模式（减少发送量）
- `--test N`：运行指定编号的测试

### 测试覆盖

| # | 测试名称 | 场景 |
|---|----------|------|
| 1 | 并发发布 | 10 线程 × 100 条/线程 = 1000 条并发发布 |
| 2 | 边发布边消费 | 发布与消费同时进行（200 条） |
| 3 | 并发声明/删除 | 30 个交换机同时声明 + 删除 |
| 4 | 连续启停消费 | 20 次启动/停止消费循环 |
| 5 | 长时间运行 | 2000 条消息连续发布 + 消费稳定性 |
| 6 | 大消息体 | 1KB / 10KB / 100KB / 1MB 消息收发 |

### 测试结果

全部 16/16 测试通过。

**并发发布性能**：

```
[压力测试 1] 并发发布 (10线程 × 100条/线程)
  总量: 1000 条消息
  耗时: 0.59s (1695 msg/s)
  发送: 1000 条
  接收: 1000 条
  发送失败: 0 次
```

**长时间运行稳定性**：

```
[压力测试 5] 长时间运行稳定性 (2000条)
  耗时: 0.59s (3361 msg/s)
  发送: 2000 条 (错误: 0)
  接收: 2000 条
```

**大消息体**：

```
[压力测试 6] 大消息体
  [1KB] ✓ 收发成功 (0.5 Mbps)
  [10KB] ✓ 收发成功 (3.7 Mbps)
  [100KB] ✓ 收发成功 (18.5 Mbps)
  [1MB] ✓ 收发成功 (35.8 Mbps)
```

---

## 五、涉及核心文件

| 文件 | 说明 |
|------|------|
| `mqserver/mq_channel.hpp` | C++ 信道管理，含 callback/basicResponse 修复 |
| `mqserver/mq_broker.hpp` | C++ 服务端 dispatcher 注册 |
| `mqserver/mq_host.hpp` | C++ 虚拟主机管理 |
| `mqserver/mq_exchange.hpp` | C++ 交换机管理器 |
| `mqserver/mq_consumer.hpp` | C++ 消费者管理器 |
| `mqserver/mq_route.hpp` | C++ 路由引擎 |
| `mq_web_control/mq_client.py` | Python MQ 客户端，含 HasField 修复 |
| `mq_web_control/mq_protocol.py` | Python 协议编解码（encode_frame / decode_frame / FrameBuffer） |
| `mq_web_control/bridge_server.py` | Flask HTTP API 桥接服务 |
| `mq_web_control/templates/index.html` | Web 前端界面 |
| `tests/integration_test.py` | 集成测试脚本（10 个场景，22 个断言） |
| `tests/stress_test.py` | 压力测试脚本（6 个场景，16 个断言） |

---

## 六、关键修复经验

1. **muduo 跨线程发送规范**：从非 IO 线程调用 `TcpConnection::send()`，必须使用 `send(const StringPiece&)` 或 `send(const std::string&)` 重载。`send(Buffer*)` 重载会捕获 Buffer 内部指针，仅在 IO 线程安全。

2. **Proto3 HasField 限制**：只有 `optional` 字段和 message 字段支持 `HasField()`。对于 string / int32 等基础类型字段，直接取值即可（proto3 默认返回零值/空字符串）。

3. **协议校验范围**：muduo ProtobufCodec 的 adler32 校验和覆盖 `nameLen(4B) + nameBytes(含\0) + protoBytes`，而非仅 protoBytes。自定义编码实现时必须保持一致的校验范围。

4. **测试要模拟真实故障**：测试消费重连时，`stop_consume()` 只发送 `basicCancelRequest`，不关闭 TCP 连接。要测试真实的断线重连，必须直接关闭 socket。
