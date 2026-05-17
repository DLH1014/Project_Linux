# BitMQ 功能增强与存储改进设计方案

## 一、概述

BitMQ 是一个基于 C++11 的自定义 AMQP 风格消息队列系统，使用 muduo 网络库、Protobuf 序列化和 SQLite 持久化。本文档针对现有代码库，设计了两大类改进：

1. **消息存储改进** — 修复现有存储层的正确性、可扩展性和可靠性问题
2. **功能增强** — 补全现有半成品功能（死信队列 DLX），以及后续的拒绝/重新入队、QoS、认证等

---

## 二、现有存储架构分析

### 2.1 存储架构

| 存储对象 | 存储方式 | 文件 |
|---------|---------|------|
| 交换机/队列/绑定元数据 | SQLite (`meta.db`) | mq_exchange.hpp, mq_queue.hpp, mq_binding.hpp |
| 消息体 | 自定义二进制文件 (`<qname>.mqd`) | mq_message.hpp |

### 2.2 消息文件格式

```
[sizeof(size_t) bytes: length][protobuf bytes][sizeof(size_t): length][protobuf bytes]...
```

### 2.3 消息生命周期

```
publish → append 写入 .mqd 文件 → 加入 _msgs 链表
consume → _msgs pop_front → 加入 _waitack_msgs
ack     → _waitack_msgs 移除 → .mqd 文件 in-place overwrite (valid="0")
GC      → valid 比例 < 50% → 读取全部有效消息 → 写入 .tmp → rename
```

### 2.4 现有问题

#### 问题 1：in-place 删除逻辑存在正确性 bug（严重）

[mq_message.hpp:61-81](mqserver/mq_message.hpp#L61-L81) `MessageMapper::remove()`：
```cpp
msg->mutable_payload()->set_valid("0");
std::string body = msg->payload().SerializeAsString();
if (body.size() != msg->length()) {  // 长度必须一致
    return false;  // 静默失败！
}
helper.write(body.c_str(), msg->offset(), body.size());
```

Protobuf 不保证修改字段值后序列化长度不变。当前 `"0"` 和 `"1"` 恰好同长故能工作，但这是脆弱的 —— 若编码方式改变或添加新字段会导致长度变化。

#### 问题 2：所有消息常驻内存（可扩展性差）

- `QueueMessage::recovery()` 通过 GC 将全部有效消息加载到内存
- 三个容器持有消息副本：`_msgs` + `_durable_msgs` + `_waitack_msgs`
- 大量消息时可能耗尽内存，无上限控制

#### 问题 3：GC 持有互斥锁期间阻塞所有操作

`gc()` 在 `remove()` 内持有 `_mutex` 时执行完整的读文件→写临时文件→删除→rename。期间该队列的所有 publish/consume/ack 全部阻塞。

#### 问题 4：sizeof(size_t) 导致 32/64 位不兼容

#### 问题 5：无崩溃恢复机制（无 WAL）

#### 问题 6：文件 I/O 无缓冲（每次操作 open/close）

---

## 三、消息存储改进方案

以下给出三个不同方向的可选方案：

### 方案 A：修复现有格式 + 独立索引文件（小改动）

**核心思路**：不改变整体架构，用索引文件替代 in-place 覆写，异步化 GC。

| 改动项 | 说明 |
|--------|------|
| 修复 in-place 删除 | 增加独立索引文件 `<qname>.idx`，ack 时只标记索引不碰 .mqd |
| 去 `_durable_msgs` 冗余 | GC 时直接从文件扫描重建索引 |
| GC 异步化 | 后台线程定时触发，不持有业务锁 |
| 定长字段 | 用 `uint32_t` 替代 `sizeof(size_t)` |

**涉及文件**：`mqserver/mq_message.hpp`

**工作量**：小～中

### 方案 B：基于 SQLite 存储消息（最彻底）

**核心思路**：用 SQLite 表替代自定义 .mqd 文件，利用 SQLite 的 ACID、索引、事务处理消息持久化。

```sql
CREATE TABLE message_table (
    id TEXT PRIMARY KEY, queue_name TEXT, properties BLOB,
    body BLOB, delivery_mode INTEGER, valid INTEGER DEFAULT 1,
    created_at INTEGER, idx INTEGER DEFAULT 0
);
CREATE INDEX idx_msg_queue ON message_table(queue_name, valid, idx);
```

| 当前操作 | SQLite 替代 |
|---------|-------------|
| insert → append 文件 | INSERT INTO message_table |
| remove → 覆写 valid | UPDATE message_table SET valid=0 |
| front → _msgs pop | SELECT ORDER BY idx LIMIT 1 |
| GC → 读/写全文件 | DELETE FROM message_table WHERE valid=0 |

**优点**：
- ACID 事务保障崩溃恢复
- 无需自定义 GC
- 按需查询，不加载全部到内存
- SQLite 已链接，无新增依赖

**涉及文件**：`mqserver/mq_message.hpp`（重写）

**工作量**：中

### 方案 C：分段文件 + 写前日志（高性能） — ✅ 已实现

**核心思路**：保留二进制文件高吞吐优势，通过分段和 WAL 解决一致性和 GC 阻塞问题。

- **分段存储**：将单文件拆分为 64MB 的段文件（`<qname>.seg.<N>`），写满后自动轮转
- **WAL**：消息先写入 `wal.log`（CRC32 校验），再写入段文件，崩溃时回放 WAL
- **内存索引**：`msg_id → {seg_id, offset, length, deleted}`，O(1) 查找，消除 in-place 覆写
- **批量 I/O**：WriteBuffer（4KB 缓冲写入）
- **按段 GC**：删除率 > 40% 的段独立压缩，不阻塞其他段

**优点**：高吞吐、崩溃恢复、按段 GC 不阻塞、无 in-place 覆写 BUG
**缺点**：实现复杂

**工作量**：大

### 方案对比

| 维度 | 方案 A | 方案 B | 方案 C |
|------|--------|--------|--------|
| 修复 in-place bug | ✅ | ✅ | ✅ |
| 减少内存占用 | 部分 | ✅ | ✅ |
| 崩溃恢复 | ❌ | ✅ | ✅ |
| GC 不阻塞 | ✅ | ✅ | ✅ |
| 工作量 | **小** | **中** | **大** |
| 依赖 | 无新增 | SQLite（已有） | CRC32（zlib 已有） |

---

## 四、功能增强设计

### 4.1 死信交换机（DLX）— 完成现有半成品

#### 业务场景
- 新闻消费失败不应直接丢弃，应路由到死信队列留作审计
- TTL 过期的新闻可转入死信交换机供后续重新发布

#### 当前状态
- `VirtualHost::deadLetterPublish()` 是**空壳**（mq_host.hpp:108-138）
- `QueueMessage::front()` 中 TTL 过期消息被 `continue` 静默跳过
- proto 字段（`dead_letter_exchange`、`dead_letter_routing_key`、`DeadLetterReason`）已定义

#### 设计

1. **`VirtualHost::routeToExchange()`** — 从 `Channel::basicPublish` 提取路由逻辑为独立方法
2. **`VirtualHost::deadLetterPublish()`** — 重写为从消息/队列获取 DLX 配置，构造新消息，调用 `routeToExchange()`
3. **`QueueMessage::front()`** — TTL 过期时设置 `dead_letter_reason=TTL_EXPIRED` 并回调 `deadLetterPublish()`

```
TTL 过期 → QueueMessage::front()
    ↓ 设置 dead_letter_reason=TTL_EXPIRED
    ↓ lock weak_ptr<VirtualHost>
    ↓
VirtualHost::deadLetterPublish(queue_name, msg)
    ↓ 从消息或队列 args 获取 dead_letter_exchange
    ↓ 构造新 BasicProperties
    ↓
routeToExchange(dlx_exchange, new_props, body)
    ↓ 查找交换机 → 获取绑定 → Router::route → 写入匹配队列
```

**涉及文件**：
- `mqserver/mq_host.hpp` — routeToExchange + deadLetterPublish 重写
- `mqserver/mq_message.hpp` — TTL 过期触发 DLX
- `mqserver/mq_channel.hpp` — basicPublish 使用 routeToExchange

### 4.2 消费者消息拒绝（basicReject）与重新入队

#### 业务场景
- 消费者暂时性失败（数据库超时）→ 重新入队让其他消费者重试
- 格式错误 → 拒绝入队，转入死信队列

#### 当前状态
- `basicRejectRequest` proto 已定义（含 `requeue`、`reason`），但未注册到 Dispatcher

#### 设计

1. `QueueMessage::reject(msg_id, requeue)` — 从 `_waitack_msgs` 移除，requeue=true 放回 `_msgs`
2. `MessageManager::reject(qname, msg_id, requeue)` — 委托到 QueueMessage
3. `VirtualHost::basicReject()` — requeue=false 时调 deadLetterPublish()
4. `Channel::basicReject()` — 服务器端处理入口
5. `Server::onBasicReject()` — 注册到 Dispatcher

**涉及文件**：mq_broker.hpp, mq_channel.hpp, mq_host.hpp, mq_message.hpp, mqclient/mq_channel.hpp

### 4.3 队列独占性与自动删除强制执行

- `exclusive` / `auto_delete` 标志已存储到 SQLite，但从未运行时检查
- Connection 增加 `_exclusive_queues` 追踪，delConnection 时清理
- 消费者清零后检查 auto_delete 触发队列删除

### 4.4 基础身份认证

- 新增 `connectionOpenRequest/Response` proto 消息
- `SimpleAuthenticator` 类验证用户名/密码
- Connection 增加 `_authenticated` 标志，所有 handler 检查

### 4.5 消费者预取（QoS）

- Consumer 增加 `prefetch_count` / `unacked_count` 字段
- `QueueConsumer::choose()` 跳过已达上限的消费者
- 新建 `basicQosRequest` proto 消息

---

## 五、实施路径

### 阶段一：DLX 补全（当前）
1. 提取 routeToExchange 到 VirtualHost
2. 重写 deadLetterPublish
3. TTL 过期触发 DLX

### 阶段二：存储层改进（已完成）
已实现方案 C — 分段文件 + WAL 存储引擎

### 阶段三：更多功能（后续讨论）
Reject → Prefetch → 独占/自动删除 → 认证
