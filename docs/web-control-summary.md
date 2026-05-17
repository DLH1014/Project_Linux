# BitMQ Web 控制界面 — 设计与实现总结

## 一、项目概述

### 1.1 背景

BitMQ 是一个基于 C++ muduo 网络库 + protobuf 实现的消息队列系统，具备完整的消息发布/消费/ACK/死信等功能。项目最初仅提供 C++ SDK 和命令行工具，缺乏可视化操作界面。为降低使用门槛和方便调试，需要提供一个 Web 控制界面。

### 1.2 总体架构

```
+-------------------+      HTTP/JSON      +-------------------+      TCP/Protobuf      +-------------------+
|                   |  <--------------->  |                   |  <------------------>  |                   |
|   Web 前端         |     端口 5000       |   Python 桥接服务   |      端口 8086        |   C++ MQ 服务器    |
|   (HTML/CSS/JS)   |                     |   (Flask)          |                       |   (muduo+protobuf) |
|                   |                     |                    |                       |                   |
+-------------------+                     +-------------------+                       +-------------------+
```

核心思路：Python 桥接服务器作为"翻译层"，将 HTTP API 请求转换为 muduo ProtobufCodec 协议的 TCP 消息，与 MQ 服务器通信。

---

## 二、项目文件结构

```
mq_web_control/
├── proto/                          # Python protobuf 编译产物
│   ├── mq_msg_pb2.py               # 消息属性定义 (BasicProperties, ExchangeType 等)
│   └── mq_proto_pb2.py             # RPC 消息定义 (request/response)
├── bridge_server.py                # Flask 桥接服务器（HTTP → TCP/Protobuf）
├── mq_protocol.py                  # muduo ProtobufCodec 帧编解码实现
├── mq_client.py                    # MQ 客户端封装（连接/信道管理/请求-响应匹配）
├── templates/
│   └── index.html                  # Web 前端单页应用
└── static/                         # （可选，样式可内嵌）

mqserver/                           # C++ 服务端
├── mq_channel.hpp                  # Channel：信道处理类（核心业务逻辑）
├── mq_connection.hpp               # Connection：连接管理
├── mq_broker.hpp                   # Server：服务器入口，消息注册与分发
├── mq_host.hpp                     # VirtualHost：虚拟主机（协调各管理器）
├── mq_exchange.hpp                 # ExchangeManager：交换机管理
├── mq_queue.hpp                    # MsgQueueManager：队列管理
├── mq_binding.hpp                  # BindingManager：绑定关系管理
├── mq_consumer.hpp                 # ConsumerManager：消费者管理
├── mq_route.hpp                    # Router：消息路由引擎
└── mq_message.hpp                  # MessageManager：消息存储与死信处理

mqcommon/
├── mq_proto.proto                  # Protobuf RPC 消息定义
├── mq_msg.proto                    # Protobuf 数据模型定义
└── mq_threadpool.hpp               # 线程池实现
```

---

## 三、muduo ProtobufCodec 协议编解码

### 3.1 帧格式

```
[4B total_len 大端][4B name_len 大端][type_name\0][protobuf 序列化数据][4B adler32 校验和 大端]
```

所有整数均为**大端（网络字节序）**。

### 3.2 校验和计算

校验和覆盖：`adler32(1, nameLen_BE(4B) + name_bytes(含\0) + proto_bytes)`

### 3.3 Python 编解码实现（mq_protocol.py）

```python
def encode_frame(type_name: str, proto_bytes: bytes) -> bytes:
    type_name_null = type_name + "\0"
    name_bytes = type_name_null.encode("utf-8")
    name_len = len(name_bytes)

    # 校验和数据: nameLen(4B 大端) + typeName + protoData
    check_data = struct.pack(">I", name_len) + name_bytes + proto_bytes
    checksum = zlib.adler32(check_data) & 0xFFFFFFFF

    # 帧主体
    body = check_data + struct.pack(">I", checksum)
    total_len = len(body)
    frame = struct.pack("!I", total_len) + body
    return frame
```

使用 `FrameBuffer` 类处理 TCP 粘包：

```python
class FrameBuffer:
    def __init__(self): self._buffer = bytearray()
    def append(self, data): self._buffer.extend(data)
    def try_decode(self):
        result = decode_frame(bytes(self._buffer))
        if result is None: return None
        type_name, proto_bytes, frame_len = result
        self._buffer = self._buffer[frame_len:]
        return type_name, proto_bytes
```

### 3.4 Protobuf 消息类型名映射

所有消息类型使用 `bitmq.` 包名前缀：

| 类型名 | Protobuf 类 |
|--------|-------------|
| `bitmq.openChannelRequest` | openChannelRequest |
| `bitmq.closeChannelRequest` | closeChannelRequest |
| `bitmq.declareExchangeRequest` | declareExchangeRequest |
| `bitmq.deleteExchangeRequest` | deleteExchangeRequest |
| `bitmq.declareQueueRequest` | declareQueueRequest |
| `bitmq.deleteQueueRequest` | deleteQueueRequest |
| `bitmq.queueBindRequest` | queueBindRequest |
| `bitmq.queueUnBindRequest` | queueUnBindRequest |
| `bitmq.basicPublishRequest` | basicPublishRequest |
| `bitmq.basicAckRequest` | basicAckRequest |
| `bitmq.basicConsumeRequest` | basicConsumeRequest |
| `bitmq.basicCancelRequest` | basicCancelRequest |
| `bitmq.basicCommonResponse` | basicCommonResponse |
| `bitmq.basicConsumeResponse` | basicConsumeResponse |

---

## 四、Python MqClient 实现要点

### 4.1 连接管理

- 启动时建立持久 TCP 连接到 MQ 服务器（127.0.0.1:8086）
- 独立接收线程（daemon）持续读取 socket，解码帧并分发
- 提供 `connect()` / `disconnect()` / `connected` 属性

### 4.2 信道管理

- `open_channel()` — 打开信道，返回 cid（UUID）
- `close_channel(cid)` — 关闭信道
- `_ensure_default_channel()` — 复用默认信道，避免频繁开关导致服务端 use-after-free

### 4.3 请求-响应匹配

```python
def _send_request(self, type_name, msg) -> basicCommonResponse:
    rid = msg.rid
    ev = threading.Event()
    result_box = {"response": None}
    with self._pending_lock:
        self._pending[rid] = (ev, result_box)
    self._sock.sendall(encode_frame(type_name, msg.SerializeToString()))
    if not ev.wait(timeout=10.0):
        raise MqError("请求超时")
    return result_box["response"]
```

接收线程通过 `_dispatch` 分发响应，匹配 rid 唤醒对应的等待者：

```python
def _dispatch(self, type_name, proto_bytes):
    msg_class = MESSAGE_TYPE_MAP.get(type_name)
    if msg_class is None: return
    msg = msg_class()
    msg.ParseFromString(proto_bytes)
    if type_name == TYPE_CONSUME_RESPONSE:
        self._handle_consume(msg)
    elif type_name == TYPE_COMMON_RESPONSE:
        self._handle_response(msg)
```

### 4.4 消费模型

- 使用独立信道启动消费（`start_consume`），长期维持订阅关系
- 服务端通过 `basicConsumeResponse` 推送消息 → Python 缓冲到内存列表
- 前端轮询 `/api/consume/messages` 获取消息
- 支持断线重连：`try_recover_consume()` 方法

### 4.5 桥接服务器连接策略

采用**双连接**架构：

```
bridge_server.py:
  mq_client      — 操作连接（交换机/队列/绑定/发布/ACK），加锁串行化
  consume_client — 消费连接（订阅/接收推送），独立加锁
```

---

## 五、Flask API 端点

| 端点 | 方法 | 说明 |
|------|------|------|
| `/` | GET | 前端页面 |
| `/api/status` | GET | 检查 MQ 服务器连接状态 |
| `/api/exchange` | POST | 声明交换机 |
| `/api/exchange` | DELETE | 删除交换机 |
| `/api/queue` | POST | 声明队列 |
| `/api/queue` | DELETE | 删除队列 |
| `/api/bind` | POST | 绑定队列到交换机 |
| `/api/unbind` | POST | 解绑 |
| `/api/publish` | POST | 发布消息 |
| `/api/consume/start` | POST | 开始消费 |
| `/api/consume/messages` | GET | 获取已消费消息（轮询） |
| `/api/consume/ack` | POST | 确认消息 |
| `/api/consume/stop` | POST | 停止消费 |

---

## 六、Web 前端功能

- **状态栏**：实时连接状态指示（在线/离线/检查中）
- **交换机管理**：声明/删除 交换机，列表展示
- **队列管理**：声明/删除 队列，列表展示
- **绑定管理**：绑定/解绑 队列到交换机（含 binding_key）
- **发布消息**：选择交换机，输入 routing_key 和消息体，支持 TTL
- **消息消费**：选择队列，开始/停止消费，实时轮询展示消息，支持 ACK 确认

**注意**：当前交换机列表和队列列表仅在客户端 JS 中维护（declare 后追加），页面刷新后列表清空。不展示绑定关系。

---

## 七、Bug 分析与修复

### Bug 1：线程池中调用 ProtobufCodec::send 导致 Buffer 悬空指针

#### 根因

muduo 的 `ProtobufCodec::send` 使用栈上局部 `Buffer`，通过 `conn->send(&buf)` 将指针投递到 IO 线程。当调用发生在**线程池**（非 IO 线程）时，函数返回后**栈上 Buffer 销毁**，IO 线程执行时读取悬空指针。

#### 调用链

```
basicPublish (IO 线程)
  └─ push threadpool → Channel::consume (线程池线程)
       └─ cp->callback() → Channel::callback (线程池线程)
            └─ _codec->send(_conn, resp)   ← BUG！
```

#### muduo 源码关键路径

```cpp
// ProtobufCodec::send (codec.cc)
void send(const TcpConnectionPtr &conn, const Message &message) {
    muduo::net::Buffer buf;      // 栈上分配
    fillEmptyBuffer(&buf, message);
    conn->send(&buf);            // 传递栈上对象指针
}                                // buf 销毁 → 内部指针悬空

// TcpConnection::send(Buffer*)
void send(Buffer* buf) {
    if (!loop_->isInLoopThread()) {
        // 非 IO 线程：捕获指针而非拷贝数据！→ buf->peek() 悬空
        loop_->runInLoop(bind(&TcpConnection::sendInLoop, this,
                               buf->peek(), buf->readableBytes()));
    }
}

// TcpConnection::send(const StringPiece&) 安全版本
void send(const StringPiece& message) {
    if (!loop_->isInLoopThread()) {
        // message.as_string() 创建副本 → 安全
        loop_->runInLoop(bind(&TcpConnection::sendInLoop, this,
                               message.as_string()));
    }
}
```

#### 影响

- 消费推送数据损坏，客户端无法正确解码
- 损坏数据导致 totalLen 超出范围，muduo 触发 `kInvalidLength` 错误回调 → `conn->shutdown()`
- 同连接其他信道受影响（单连接模式下操作连接也会断开）
- C++ 客户端在低负载下"碰巧"能工作（栈内存释放后短时间内内容不变）

#### 修复

见 [bug-threadpool-send-dangling-buffer.md](bug-threadpool-send-dangling-buffer.md) 详细文档。

**修改文件**：[mq_channel.hpp](../mqserver/mq_channel.hpp)

```cpp
// 修复前：_codec->send 内部使用栈上 Buffer → 悬空指针
_codec->send(_conn, resp);

// 修复后：fillEmptyBuffer + StringPiece send → 内部拷贝数据
muduo::net::Buffer buf;
ProtobufCodec::fillEmptyBuffer(&buf, resp);
_conn->send(buf.toStringPiece());
```

共修复两处：
1. `Channel::callback()`（第 155-171 行）— 消费者回调，线程池中执行
2. `Channel::basicResponse()`（第 202-209 行）— 通用响应，防御性修复

#### 同类问题定位线索

muduo 中 `TcpConnection::send` 有三个重载：
- `send(const void*, int)` — 指针，不安全
- `send(Buffer*)` — 指针，不安全（非 IO 线程）
- `send(const StringPiece&)` — 值拷贝，安全（非 IO 线程） ✅

项目中搜索 `conn->send` 和 `codec->send` 调用，评估是否在 IO 线程中执行：
- `mq_connection.hpp` 中的调用在 IO 线程（`onConnection` 回调中），安全
- `mq_channel.hpp:callback()` 在线程池中执行，不安全 ← 修复点

---

### Bug 2：Proto3 HasField 导致 Python 客户端接收线程崩溃

#### 根因

proto3 中 `HasField()` 不能用于**非 message、非 optional 的标量字段**（如 `string`、`int32`）。Python protobuf 库会抛出 `ValueError`。

#### 错误信息

```
ValueError: Can't test non-optional, non-submessage field "BasicProperties.id" for presence in proto3.
```

#### 触发流程

```
服务端推送 basicConsumeResponse
  └─ _handle_consume(msg)
       └─ msg.properties.HasField("id")     ← ValueError！
            └─ 异常传播到 _recv_loop
                 └─ _running = False → connected = False
```

这导致：客户端看起来"已连接" → 发布消息后消费推送到达 → 接收线程崩溃 → `connected` 变为 `False` → 后续轮询拿不到消息。

#### 修复

**修改文件**：[mq_client.py](../mq_web_control/mq_client.py:162-170)

```python
# 修复前：
"message_id": msg.properties.id if msg.properties.HasField("id") else "",
"routing_key": msg.properties.routing_key if msg.properties.HasField("routing_key") else "",

# 修复后（proto3 标量字段直接取值）：
"message_id": msg.properties.id,
"routing_key": msg.properties.routing_key,
```

proto3 中未设置的标量字段返回默认值（`string` → `""`，`int32` → `0`），符合需求。

---

### Bug 3：Python 编解码校验和计算范围错误

#### 根因

初始实现中只对 `proto_bytes` 计算 adler32：

```python
# ❌ 错误：只校验 protobuf 数据
checksum = zlib.adler32(proto_bytes) & 0xFFFFFFFF
```

但 muduo C++ 代码中 `ProtobufCodec::fillEmptyBuffer` 计算的是 `adler32(1, nameLen_BE(4B) + name_bytes + proto_bytes)`。

#### 修复

**修改文件**：[mq_protocol.py](../mq_web_control/mq_protocol.py:37)

```python
# ✅ 正确：校验 nameLen + typeName + protoData
check_data = struct.pack(">I", name_len) + name_bytes + proto_bytes
checksum = zlib.adler32(check_data, 1) & 0xFFFFFFFF
```

注意 `zlib.adler32(data, 1)` 对应 C++ 的 `adler32(1, data, len)`。

---

### 附：Channel 裸指针 use-after-free 风险

#### 问题

```cpp
auto task = std::bind(&Channel::consume, this, binding.first);
_pool->push(task);
```

`this` 是发布者信道的裸指针。若在线程池执行前该信道被关闭，`this` 已悬空。

#### 当前规避

Python MqClient 使用 `_ensure_default_channel()` 复用默认信道，避免频繁开/关信道的操作，信道在整个客户端生命周期内保持存活。

---

## 八、Bug 修复验证

### 验证工具

| 脚本 | 说明 |
|------|------|
| `/tmp/test_single.py` | 单连接模式端到端测试（发布+消费同连接） |
| `/tmp/test_diag.py` | 诊断测试（带详细日志的接收循环） |
| `/tmp/raw_test.py` | 原始 TCP 测试（16 进制 dump 验证协议编码） |

### 验证步骤

```bash
# 1. 启动 MQ 服务器
cd mqserver && ./mqserver

# 2. 运行诊断测试
python3 /tmp/test_diag.py

# 3. 启动桥接服务器
cd mq_web_control && python3 bridge_server.py

# 4. 通过 curl 测试流程
curl -X POST http://127.0.0.1:5000/api/exchange \
  -H 'Content-Type: application/json' \
  -d '{"name":"test_ex","type":"FANOUT","durable":true}'

curl -X POST http://127.0.0.1:5000/api/queue \
  -H 'Content-Type: application/json' \
  -d '{"name":"test_q","durable":true}'

curl -X POST http://127.0.0.1:5000/api/bind \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"test_ex","queue":"test_q","binding_key":"test_q"}'

curl -X POST http://127.0.0.1:5000/api/consume/start \
  -H 'Content-Type: application/json' \
  -d '{"queue_name":"test_q","auto_ack":true}'

curl -X POST http://127.0.0.1:5000/api/publish \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"test_ex","body":"Hello Web!","routing_key":"test_q"}'

sleep 1
curl http://127.0.0.1:5000/api/consume/messages
# 预期: {"ok":true,"messages":[{"body":"Hello Web!",...}]}
```

---

## 九、第二阶段设计方案（未实现）

### 9.1 需求

在现有 Web 界面基础上，展示服务端当前已声明的**交换机**、**队列**、**绑定关系**。

### 9.2 现有能力分析

| 数据 | C++ 服务端 | 客户端/桥接 |
|------|-----------|------------|
| 交换机列表 | ExchangeManager 缺少 `allExchanges()` 方法 | 无接口 |
| 队列列表 | ✅ MsgQueueManager::allQueues() 已存在 | 无接口 |
| 绑定列表 | BindingManager 缺少 `allBindings()` 方法 | 无接口 |
| Protobuf 消息 | 无对应的查询 request/response 类型 | 无 |
| Python 客户端 | - | 无 list 方法 |
| Flask 端点 | - | 无查询端点 |

### 9.3 方案概要

全链路扩展：新增 Protobuf 查询消息 → C++ 服务端处理 → Python 客户端方法 → Flask 端点 → 前端展示。

#### 9.3.1 新增 Protobuf 消息类型

```protobuf
// 3 组 request/response + 3 个 meta 消息
message listExchangesRequest  { string rid = 1; string cid = 2; };
message listExchangesResponse { string rid = 1; repeated ExchangeMeta exchanges = 2; };
message ExchangeMeta { string name = 1; ExchangeType type = 2; bool durable = 3; bool auto_delete = 4; };

message listQueuesRequest  { string rid = 1; string cid = 2; };
message listQueuesResponse { string rid = 1; repeated QueueMeta queues = 2; };
message QueueMeta { string name = 1; bool durable = 2; bool exclusive = 3; bool auto_delete = 4; };

message listBindingsRequest  { string rid = 1; string cid = 2; };
message listBindingsResponse { string rid = 1; repeated BindingMeta bindings = 2; };
message BindingMeta { string exchange_name = 1; string queue_name = 2; string binding_key = 3; };
```

#### 9.3.2 C++ 服务端改动

| 文件 | 改动 |
|------|------|
| `mqcommon/mq_proto.proto` | 新增 9 个 message |
| `mqserver/mq_exchange.hpp` | ExchangeManager 新增 `ExchangeMap allExchanges()`（加锁返回 `_exchanges` 副本） |
| `mqserver/mq_binding.hpp` | BindingManager 新增 `BindingMap allBindings()`（加锁返回 `_bindings` 副本） |
| `mqserver/mq_host.hpp` | VirtualHost 新增 `allExchanges()` / `allBindings()` 透传方法 |
| `mqserver/mq_channel.hpp` | Channel 新增 `listExchanges()` / `listQueues()` / `listBindings()` handler |
| `mqserver/mq_broker.hpp` | Server 注册 3 个新消息回调 + 3 个 on* 方法 |

#### 9.3.3 Python 侧改动

| 文件 | 改动 |
|------|------|
| `mq_web_control/mq_client.py` | 新增 `list_exchanges()` / `list_queues()` / `list_bindings()` 方法，扩展 `_dispatch` 分发 |
| `mq_web_control/bridge_server.py` | 新增 3 个 GET 端点: `/api/exchanges`, `/api/queues`, `/api/bindings` |
| `templates/index.html` | 页面加载自动拉取列表、绑定关系可视化、操作后自动刷新 |

#### 9.3.4 UI 布局

```
+--------------------------------------------------+
|  状态栏: [连接状态] [交换机:N] [队列:N] [绑定:N]   |
+--------------------------------------------------+
| 交换机管理                    |  队列管理           |
| [列表: 名称 + 类型]          |  [列表: 名称 + 标志] |
| [声明/删除表单]              |  [声明/删除表单]     |
+------------------------------+---------------------+
| 绑定关系 (全宽)                                    |
| 交换机 ↔ 队列 [binding_key]  (删除)               |
+--------------------------------------------------+
| 发布消息                        | 消息消费          |
+--------------------------------+------------------+
```

#### 9.3.5 状态

该设计方案已完成（参见 plan: `logical-percolating-dawn.md`），**未进入实现阶段**。

---

## 十、关键技术决策记录

| 决策 | 选择 | 理由 |
|------|------|------|
| 桥接语言 | Python (Flask) | 快速开发，protobuf 原生支持，适合胶水层角色 |
| 连接模式 | 双连接（操作 + 消费） | 隔离服务端线程池 Bug 影响范围 |
| 信道管理 | 默认信道复用 | 避免频繁开/关信道导致 use-after-free |
| 消费消息获取 | 前端轮询（2s 间隔） | 实现简单，无需 WebSocket，适合低并发管理界面 |
| 帧编解码 | 纯 Python (struct + zlib) | 无需第三方依赖，与 muduo ProtobufCodec 兼容 |
| 查询接口设计 | 请求-响应（带 rid） | 复用现有 `_send_request` + `_pending` 匹配机制 |
