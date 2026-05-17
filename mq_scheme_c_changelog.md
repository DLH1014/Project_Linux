# 方案C 实现变更记录 — 分段文件 + WAL 存储引擎

## 概述

将消息存储从单文件 `.mqd` + in-place 覆写 + full-GC 方案，迁移为 **分段文件 + WAL（Write-Ahead Log）** 方案。元数据（交换机、队列、绑定）仍使用 SQLite 不变。

## 变更文件

| 文件 | 改动类型 |
|------|---------|
| `mqcommon/mq_helper.hpp` | 新增 CRC32 工具函数、WriteBuffer 类 |
| `mqserver/mq_message.hpp` | 重写 MessageMapper → SegmentFileManager，简化 QueueMessage |

---

## mqcommon/mq_helper.hpp 变更

### 新增头文件
```cpp
#include <zlib.h>     // crc32()
#include <fcntl.h>    // ::open()
#include <unistd.h>   // ::write(), ::close(), ::fdatasync()
```

### 新增函数

**`crc32_wal(data, len)`** — 基于 zlib 的 CRC32 校验函数，用于 WAL 条目完整性校验。

### 新增类：`WriteBuffer`

4KB 缓冲写入器：
- `open(filename)` — 以 O_WRONLY | O_CREAT | O_APPEND 模式打开文件
- `append(data, len)` — 写入缓冲区（超 4KB 自动刷盘，超大写入直写）
- `flush()` — 缓冲区内容写入文件系统
- `sync()` — flush + fdatasync 落盘
- `close()` — flush + close(fd)

---

## mqserver/mq_message.hpp 变更（核心）

### 旧架构（MessageMapper）

```
<basedir>/<qname>.mqd          # 单文件，所有消息
<basedir>/<qname>.mqd.tmp      # GC 临时文件

文件格式: [sizeof(size_t)][protobuf bytes]...
写入: append 到文件末尾
删除: in-place overwrite (set valid="0") — 潜在 BUG
GC: 全文件读取 → 写 .tmp → rename (持有锁，阻塞所有操作)

QueueMessage 内部:
  _msgs           — 待推送消息链表
  _durable_msgs   — 持久化消息哈希 (冗余!)
  _waitack_msgs   — 待确认消息哈希
  _valid_count    — 手动维护的计数器
  _total_count    — 手动维护的计数器
```

### 新架构（SegmentFileManager）

```
<basedir>/<qname>/
  ├── wal.log                  # 写前日志 (WAL)
  ├── <qname>.seg.00000       # 段文件 0 (最大 64MB)
  ├── <qname>.seg.00001       # 段文件 1 (自动轮转)
  └── ...

段文件格式: [uint32_t msglen][protobuf bytes][uint32_t msglen]...
WAL条目格式: [uint32_t crc32][uint32_t body_len][body]
  类型1 (INSERT): body = [0x01][serialized Payload]
  类型2 (ACK):    body = [0x02][msg_id string]

队列目录结构 (对比):
  旧: data/main_queue.mqd
  新: data/main_queue/main_queue.seg.00000 + data/main_queue/wal.log

QueueMessage 内部 (简化后):
  _msgs           — 待推送消息链表
  _waitack_msgs   — 待确认消息哈希
  _seg_manager    — 段文件管理器 (替代 _mapper + _durable_msgs + 计数器)
```

### SegmentFileManager 核心方法

#### `insert(msg)`
1. 序列化 payload
2. 写 WAL INSERT 条目（CRC32 校验）
3. 写段文件（[msglen][payload]）
4. 段满 64MB → 轮转（关闭当前段，创建新段）
5. 更新内存索引 `msg_id → {seg_id, offset, msg_len, deleted=false}`

#### `ack(msg_id)`
1. 写 WAL ACK 条目（CRC32 校验）
2. 标记索引 `deleted=true`
3. **不碰段文件**（消除了 in-place 覆写 BUG）

#### `recovery()`
1. 列出所有 `*.seg.*` 文件，按编号排序
2. 顺序扫描每个段文件，解析每一条消息的 msg_id，构建索引
3. 回放 WAL：
   - INSERT：如段文件中不存在该消息（崩溃前 WAL 已写、段文件未写完），重建消息并写入当前段
   - ACK：标记对应索引条目已删除
4. 从段文件加载有效消息到 `list<MessagePtr>` 返回

#### `gc()`
- 由定时器触发（不再在 `remove()` 中同步触发）
- 检查每个非活跃段文件：
  - 消息数 ≥ 100 且 删除率 > 40% → 压缩
- `compactSegment(seg_id)`：
  1. 收集段中所有有效消息
  2. 写入 `<segment>.tmp`
  3. rename 覆盖原段文件
  4. 更新索引偏移

#### `clear()`
- 关闭所有 WriteBuffer
- 删除所有段文件和 WAL
- 清空索引和计数器

### QueueMessage 简化

| 项目 | 旧 | 新 |
|------|----|----|
| 成员 | `MessageMapper _mapper` | `SegmentFileManager _seg_manager` |
| 成员 | `unordered_map _durable_msgs` | ❌ 删除（由 SegmentFileManager 索引替代） |
| 成员 | `size_t _valid_count` | ❌ 删除（由 SegmentFileManager 管理） |
| 成员 | `size_t _total_count` | ❌ 删除（由 SegmentFileManager 管理） |
| 方法 | `GCCheck()` + `gc()` inline | `gc()` 委托到 `_seg_manager.gc()` |
| insert | 手动写旧格式 + 插入 `_durable_msgs` | 委托 `_seg_manager.insert()` |
| remove | `_mapper.remove()` + GC检查 | `_seg_manager.ack(msg_id)`（无 GC） |
| expireFront | `_mapper.remove()` + 计数器递减 | `_seg_manager.ack(msg_id)` |
| front | 同上 | 同上 |

### MessageManager 变更

修改 `expireMessages()`：在 `expireFront()` 之后增加 `qmp->gc()` 调用，利用同一 timer tick 触发后台 GC。

---

## 编译验证

```
mqserver  — g++ -g -std=c++11 ...   编译通过，0 warning
mqclient  — g++ -g -std=c++11 ...   编译通过，0 warning
```

## 测试验证

### DLX 测试（端到端）
1. 启动 server，清理旧数据
2. 运行 `dlx_test`：
   - 创建 dlx_exchange（FANOUT）→ dlx_queue
   - 创建 main_exchange（FANOUT）→ main_queue（配置死信交换机）
   - 发送 TTL=50ms 消息
   - 等待 200ms → 消息过期 → DLX 路由到 dlx_queue
   - 消费 dlx_queue → 收到消息
   - **退出码 0 — 测试通过**

### 文件结构验证
```
data/meta.db                                  — SQLite（不变）
data/main_queue/main_queue.seg.00000          — 段文件（103 字节）
data/main_queue/wal.log                       — WAL（153 字节）
data/dlx_queue/dlx_queue.seg.00000            — 段文件（116 字节）
data/dlx_queue/wal.log                        — WAL（166 字节）
```
无 `.mqd` 文件残留。

---

## 设计文档同步

更新 `mq_design.md` 标记方案 C 为「已实现」状态。

---

## 补充：ACK 超时重传 + 消费者内存去重

### 变更内容

新增 **ACK 超时检测**、**消费者断线重投**、**redelivered 标记** 和 **消费者内存去重 (DedupHelper)** 四大机制，保证 at-least-once 投递语义下消费者侧的幂等处理。

### 变更文件

| 文件 | 改动类型 |
|------|---------|
| `mqcommon/mq_msg.proto` | BasicProperties 新增 `redelivered` 字段 |
| `mqcommon/mq_helper.hpp` | 新增 DedupHelper 内存去重工具类 |
| `mqserver/mq_message.hpp` | 新增 DeliveryEntry、requeue、超时检测 |
| `mqserver/mq_host.hpp` | 新增 requeueConsumerMessages、updateDeliveryConsumer |
| `mqserver/mq_channel.hpp` | 析构时断线重投、callback 回传 redelivered |
| `mqserver/mq_broker.hpp` | deliverOne 关联 consumer_tag |

---

### 详细说明

#### 1. mqcommon/mq_msg.proto

BasicProperties 增加 `optional bool redelivered = 14;` — 标记消息是否为重投。

#### 2. mqcommon/mq_helper.hpp

新增 `DedupHelper` 类，提供消费者端内存去重：
- `tryProcess(msg_id, redelivered)` — 非重投直接放行；重投时检查已处理集合
- `markProcessed(msg_id)` — 处理成功后标记
- `remove(msg_id)` — 业务失败时移除，允许后续重试
- `setMaxSize(n)` — 防止内存无限增长

#### 3. mqserver/mq_message.hpp

**新增 `DeliveryEntry` 结构：**
```cpp
struct DeliveryEntry {
    MessagePtr msg;
    uint64_t deliver_time;    // 投递时间戳
    std::string consumer_tag; // 投递给哪个消费者
};
```

将 `_waitack_msgs` 类型从 `map<string, MessagePtr>` 改为 `map<string, DeliveryEntry>`。

**新增方法：**

- `front(consumer_tag)` — 投递时记录 deliver_time 和 consumer_tag
- `updateDeliveryConsumer(msg_id, consumer_tag)` — 投递后关联消费者标签
- `requeueByConsumer(consumer_tag)` — 消费者断线时，将其未 ACK 消息重新入队，标记 redelivered=true
- `checkWaitackTimeout(timeout_ms, max_retries)` — 定时器检查超时未 ACK 消息：
  - retry_count < max_retries → 重新入队头部，retry_count++
  - retry_count >= max_retries → 转入死信队列 (DeadLetterReason)

**MessageManager 新增：**
- `expireMessages()` 增加 `checkWaitackTimeout()` 调用
- `updateDeliveryConsumer()` — 委托到 QueueMessage
- `requeueByConsumer()` — 委托到 QueueMessage

#### 4. mqserver/mq_host.hpp

VirtualHost 新增：
- `updateDeliveryConsumer(qname, msg_id, consumer_tag)` — 委托到 MessageManager
- `requeueConsumerMessages(consumer_tag, qname)` — 委托到 MessageManager

#### 5. mqserver/mq_channel.hpp

- **析构函数**：先调用 `_host->requeueConsumerMessages()`，再移除消费者
- **callback**：在 basicConsumeResponse 中回传 `redelivered` 标记
- **consume**：投递后调用 `_host->updateDeliveryConsumer()` 关联消费者标签

#### 6. mqserver/mq_broker.hpp

- **deliverOne**：投递后调用 `_virtual_host->updateDeliveryConsumer()` 关联消费者标签

---

### 端到端流程

```
消息投递 (basicConsume)
  → QueueMessage::front() → pop from _msgs → push to _waitack_msgs (DeliveryEntry)
    ↓ 投递完成后关联 consumer_tag
    ↓
Channel::consume → cp->callback() → 发送 basicConsumeResponse（含 redelivered 标记）

定时器 (1s) → expireMessages():
  ├→ expireFront()     — TTL 过期检查
  ├→ checkWaitackTimeout() — ACK 超时检查（默认30s）
  │    ├→ retry<max → requeue 到 _msgs 头部 (redelivered=true)
  │    └→ retry≥max → 转入死信 (DeadLetterReason::MAX_RETRIES_EXCEEDED)
  └→ gc()              — 段文件 GC

消费者断线 (TCP close)
  → Channel::~Channel()
    → _host->requeueConsumerMessages(tag, qname)
      → QueueMessage::requeueByConsumer(tag)
        → 将 _waitack_msgs 中该消费者的消息放回 _msgs 头部

消费者端去重 (DedupHelper):
  onMessage(msg):
    if msg.redelivered && !dedup.tryProcess(msg.id, true):
      basicAck(msg.id)     # 重复消息，直接 ACK
      return
    try:
      businessProcess(msg.body)
      dedup.markProcessed(msg.id)
      basicAck(msg.id)
    catch:
      dedup.remove(msg.id) # 允许重试
      throw
```

### 编译验证

```
mqserver  — g++ -g -std=c++11 ...   编译通过，0 warning
mqclient  — g++ -g -std=c++11 ...   编译通过，0 warning
```

### 测试验证

1. DLX 测试 — 退出码 0，通过
2. 发布/消费端到端 — 12/12 消息正常投递
3. 服务端正常处理关闭和 Consumer 断线
