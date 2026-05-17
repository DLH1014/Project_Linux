# Bug: 线程池中调用 ProtobufCodec::send 导致 Buffer 悬空指针

## 概述

**发现时间**：2026-05-03  
**影响组件**：`mqserver/mq_channel.hpp`、`mqserver/mq_broker.hpp`  
**严重程度**：高 — 消费推送数据损坏，连接异常断开  
**根因类型**：数据竞争（Data Race）/ 悬空指针（Dangling Pointer）

---

## 问题描述

当客户端发布消息（`basicPublish`）时，服务端将消息存入队列后，通过线程池异步触发消费投递（`Channel::consume`）。该投递动作在**线程池**（非 IO 线程）中调用 `ProtobufCodec::send`，而 muduo 的 `ProtobufCodec::send` 内部使用**栈上局部 Buffer**，并通过 `TcpConnection::send(Buffer*)` 将 `sendInLoop` 投递到 IO 线程队列。当局部 Buffer 离开作用域后，其内部数据指针变为悬空，IO 线程执行时读取到的是已释放/已覆盖的垃圾数据。

---

## 详细技术分析

### 1. 调用链

```
basicPublish (IO 线程)
  └─ push threadpool task ──→ Channel::consume (线程池线程)
                                 └─ _cmp->choose(qname) → Consumer::ptr cp
                                    └─ cp->callback(tag, props, body)
                                       └─ Channel::callback (线程池线程)
                                          └─ _codec->send(_conn, resp)   ← BUG

ProtobufCodec::send (codec.cc)
  └─ muduo::net::Buffer buf;                  // 栈上分配
  └─ fillEmptyBuffer(&buf, message);          // 写入 protobuf 数据
  └─ conn->send(&buf);                        // 投递到 IO 线程
                                               //   ↓
                                            buf 离开作用域 → 内部内存释放
                                               //   ↓
TcpConnection::send(Buffer* buf)
  └─ loop_->runInLoop(std::bind(&TcpConnection::sendInLoop,
                                this,
                                buf->peek(),       // 悬空指针（指向已释放内存）
                                buf->readableBytes()))  // 值拷贝，长度正确

TcpConnection::sendInLoop (IO 线程执行)
  └─ outputBuffer_.append(data, len);          // data 是悬空指针 → 读取垃圾数据
```

### 2. 关键代码位置

#### 服务端入口 — `mq_broker.hpp:248-263`

```cpp
void onBasicPublish(const muduo::net::TcpConnectionPtr &conn,
                    const basicPublishRequestPtr &message, muduo::Timestamp)
{
    // ... 获取 Channel ...
    return cp->basicPublish(message);
}
```

#### 线程池投递消费任务 — `mq_channel.hpp:114-125`

```cpp
void basicPublish(const basicPublishRequestPtr &req)
{
    // ... 路由消息到队列 ...

    // 向所有匹配的队列推送消费任务（异步投递）
    MsgQueueBindingMap mqbm = _host->exchangeBindings(req->exchange_name());
    for (auto &binding : mqbm) {
        if (Router::route(ep->type, routing_key, binding.second->binding_key)) {
            auto task = std::bind(&Channel::consume, this, binding.first);
            _pool->push(task);   // ← 线程池执行 consume, this 可能已销毁
        }
    }
    return basicResponse(true, req->rid(), req->cid());
}
```

#### 线程池中回调消费者 — `mq_channel.hpp:154-171`

```cpp
void callback(const std::string tag, const BasicProperties *bp, const std::string &body)
{
    basicConsumeResponse resp;
    resp.set_cid(_cid);
    resp.set_body(body);
    resp.set_consumer_tag(tag);
    // ... 填充 properties ...
    _codec->send(_conn, resp);   // ← 线程池中调用，局部 Buffer 悬空
}
```

#### muduo 源码 — `codec.cc`

```cpp
void ProtobufCodec::send(const TcpConnectionPtr &conn,
                         const ::google::protobuf::Message &message)
{
    muduo::net::Buffer buf;          // 栈上分配！
    fillEmptyBuffer(&buf, message);
    conn->send(&buf);                // 传入栈上对象的指针
}                                    // buf 销毁，内部内存释放
```

#### muduo 源码 — `TcpConnection::send`

```cpp
void TcpConnection::send(Buffer* buf)
{
    if (state_ == kConnected) {
        if (loop_->isInLoopThread()) {
            sendInLoop(buf->peek(), buf->readableBytes());
            buf->retrieveAll();
        } else {
            // 非 IO 线程：捕获指针，而非拷贝数据
            loop_->runInLoop(std::bind(&TcpConnection::sendInLoop, this,
                                        buf->peek(),            // ← 悬空指针
                                        buf->readableBytes())); // ← 值拷贝，OK
        }
    }
}
```

### 3. 为什么 TcpConnection::send(const string&) 是安全的

muduo 同时提供 `send(const string&)` 重载：

```cpp
void TcpConnection::send(const StringPiece& message)
{
    if (state_ == kConnected) {
        if (loop_->isInLoopThread()) {
            sendInLoop(message);
        } else {
            // 转换为 string 再 bind → 数据被拷贝
            loop_->runInLoop(std::bind(&TcpConnection::sendInLoop,
                                       this, message.as_string()));
        }
    }
}
```

`message.as_string()` 创建一个 `std::string` 副本，按值绑定到回调中。IO 线程执行时操作的是自己的副本，不存在悬空指针问题。

---

## 影响范围

### 触发条件

1. 客户端订阅队列消费（`basicConsume`）
2. 有消息发布到该队列（`basicPublish`）
3. 服务端线程池执行投递任务时触发 `callback` → `_codec->send`

### 连锁影响

| 影响 | 说明 |
|------|------|
| **消费消息损坏** | 线程池推送的 `basicConsumeResponse` 帧数据损坏，客户端无法正确解码 |
| **连接断开** | 损坏数据中前 4 字节（totalLen）可能是随机值，超出 `[10B, 64MB]` 范围时 muduo `ProtobufCodec` 触发 `kInvalidLength` 错误回调，`defaultErrorCallback` 执行 `conn->shutdown()` |
| **同连接其他信道受影响** | 如果发布者和消费者共用同一 TCP 连接（如 Python MqClient 单连接模式），损坏数据会破坏该连接上的所有通信 |
| **消息丢失** | 连接断开后，已投递但客户端未收到的消息丢失（除非服务端有重投机制） |
| **隐蔽性高** | C++ 客户端在低负载下"碰巧"能工作，因为栈内存释放后短时间内内容不变，IO 线程快速执行时读取到的是正确数据。这让问题容易被忽视 |

### 受影响场景

| 场景 | 表现 |
|------|------|
| C++ consume_client 独立进程测试 | 大概率正常（栈数据未覆盖） |
| C++ consume_client + publish_client 交替运行 | 偶发断连 |
| Python MqClient 单连接模式（发布+消费同连接） | 必定断连 |
| Python MqClient 分离连接模式 | 消费连接必定断连，操作连接正常 |
| 高并发/高负载 | 所有场景均会触发 |

---

## 复现步骤

### 稳定复现（Python 客户端）

```python
from mq_client import MqClient
import time

client = MqClient(host="127.0.0.1", port=8086)
client.connect()

# 1. 声明资源
client.declare_exchange("test_ex", 2, True, False)
client.declare_queue("test_q", True, False, False)
client.queue_bind("test_ex", "test_q", "test_q")

# 2. 开始消费（在同一连接上）
consumer_tag = client.start_consume("test_q", True)
print(f"Consumer tag: {consumer_tag}")

# 3. 发布消息触发推送
client.publish("test_ex", "hello", "test_q")
time.sleep(0.5)

# 4. 检查连接状态
print(f"Connected: {client.connected}")      # 输出: False
print(f"Messages: {client.get_consumed_messages()}")  # 输出: []
```

### 偶发复现（C++ consume_client）

运行 `consume_client` 和 `publish_client` 多次交替执行，观察是否出现连接断开或消息丢失。

---

## 修复方案

### 方案一：在 Channel::callback 中使用 StringPiece send

**修改文件**：`mqserver/mq_channel.hpp`

```cpp
void callback(const std::string tag, const BasicProperties *bp, const std::string &body)
{
    basicConsumeResponse resp;
    resp.set_cid(_cid);
    resp.set_body(body);
    resp.set_consumer_tag(tag);
    if (bp) {
        resp.mutable_properties()->set_id(bp->id());
        resp.mutable_properties()->set_delivery_mode(bp->delivery_mode());
        resp.mutable_properties()->set_routing_key(bp->routing_key());
        if (bp->has_redelivered())
            resp.mutable_properties()->set_redelivered(bp->redelivered());
    }

    // 修复前：
    // _codec->send(_conn, resp);  // 局部 Buffer → 悬空指针

    // 修复后：使用 fillEmptyBuffer + StringPiece send
    muduo::net::Buffer buf;
    fillEmptyBuffer(&buf, resp);
    _conn->send(buf.toStringPiece());  // StringPiece send 内部拷贝数据
}
```

**原理**：`TcpConnection::send(const StringPiece&)` 在非 IO 线程调用时，会将 `StringPiece` 转换为 `std::string` 再绑定到 `sendInLoop`，不存在悬空指针问题。

### 方案二：在 basicResponse 中也使用 StringPiece send

`basicResponse` 同样可能在线程池或 IO 线程中调用，建议一并修复：

```cpp
void basicResponse(bool ok, const std::string &rid, const std::string &cid)
{
    basicCommonResponse resp;
    resp.set_rid(rid);
    resp.set_cid(cid);
    resp.set_ok(ok);

    // 修复前：
    // _codec->send(_conn, resp);

    // 修复后：
    muduo::net::Buffer buf;
    fillEmptyBuffer(&buf, resp);
    _conn->send(buf.toStringPiece());
}
```

### 方案三：转移到 IO 线程执行 send

```cpp
void callback(const std::string tag, const BasicProperties *bp, const std::string &body)
{
    basicConsumeResponse resp;
    // ... 填充 resp ...

    // 在 IO 线程中执行 send，避免跨线程 Buffer 问题
    _conn->getLoop()->runInLoop(std::bind(&ProtobufCodec::send,
                                          _codec, _conn, resp));
}
```

**注意**：ProtobufCodec::send 内部仍使用局部 Buffer，但由于在 IO 线程中调用，`conn->send(&buf)` 会走 `isInLoopThread()` 分支，同步执行 `sendInLoop`，不会产生悬空指针。

### 方案对比

| 方案 | 改动量 | 性能 | 安全性 |
|------|--------|------|--------|
| 方案一（StringPiece） | 小 | 优（一次序列化） | 高 |
| 方案二（BasicResponse） | 中 | 优 | 高（覆盖全部 send 调用） |
| 方案三（IO 线程） | 小 | 中（一次额外 runInLoop） | 高 |

**推荐方案二**，因为 `basicResponse` 方法同样可能被多处调用，统一修复更安全。

---

## 临时规避措施（不改服务端代码）

如果无法修改 C++ 服务端代码，可以通过客户端分离连接来规避：

### Python 客户端：分离操作连接和消费连接

```
mq_client.py 中的设计：

操作连接 (MqClient.ops_conn)
  ├── declare_exchange / delete_exchange
  ├── declare_queue / delete_queue
  ├── queue_bind / queue_unbind
  ├── publish
  └── ack

消费连接 (MqClient.consume_conn)
  ├── start_consume
  ├── get_consumed_messages
  └── stop_consume
```

由于线程池 send 损坏的数据只发送到**消费者连接**，操作连接保持正常。消费连接断开后可通过自动重连+重新订阅来恢复。

### 消费连接自动恢复机制

```python
def try_recover_consume(self) -> bool:
    """检测消费连接是否断开，若断开则重连并重启消费"""
    if self.connected:
        return True
    if not self._consume_tag:
        return False

    try:
        self.connect()  # 新 TCP 连接
        self.start_consume(self._consume_queue_name,
                          self._consume_auto_ack)  # 重新订阅
        return True
    except Exception:
        return False
```

**局限**：消费连接断开期间推送的消息会丢失（除非服务端有重新投递机制）。

---

## 补充发现：Channel 裸指针 use-after-free

### 问题

`mq_channel.hpp:120-121` 中：

```cpp
auto task = std::bind(&Channel::consume, this, binding.first);
_pool->push(task);
```

`this` 是**发布者信道**的裸指针。如果在线程池执行前，该信道被关闭（`ChannelManager::closeChannel` → `_channels.erase(id)` → `Channel` 析构），那么线程池中执行 `consume` 时 `this` 已悬空。

### 触发场景

Python MqClient **开/关每个操作的信道**（旧版实现）：
```
publish → openChannel → basicPublish → closeChannel → 线程池 consume 执行时 this 已销毁
```

### 当前规避

MqClient 改用**默认信道复用**（`_ensure_default_channel`），避免频繁开/关信道，信道在整个客户端生命周期内保持存活。

---

## 总结

| 项目 | 内容 |
|------|------|
| **根因** | 线程池中调用 `ProtobufCodec::send` 导致栈上 Buffer 悬空指针 |
| **直接表现** | 消费推送数据损坏，连接断开 |
| **隐蔽性** | C++ 客户端在低负载下碰巧能工作，问题被掩盖 |
| **修复位置** | `mq_channel.hpp:170` — `Channel::callback` 中的 `_codec->send` |
| **修复方法** | `fillEmptyBuffer` + `conn->send(StringPiece)` 替代 `_codec->send` |
| **临时规避** | 客户端分离操作连接和消费连接 |
| **严重程度** | 高 — 阻塞 Web 控制界面完整的发布→消费→ACK 流程 |
