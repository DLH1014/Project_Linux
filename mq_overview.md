# BitMQ 项目总体说明文档

## 一、项目概述

BitMQ 是一个轻量级消息队列中间件，参考 RabbitMQ / AMQP 协议设计，使用 C++11 实现。它提供**交换机（Exchange）→ 绑定（Binding）→ 队列（Queue）** 的路由模型，支持 **Direct / Fanout / Topic** 三种路由模式，具备消息持久化、死信转发（DLX）、ACK 超时重传、消费者端去重等可靠性机制。

整个项目不依赖 RabbitMQ 或任何商业软件，仅基于开源库：
- **muduo** — Reactor 模型的网络库，负责 TCP 通信和事件循环
- **protobuf** — 消息序列化和 RPC 协议定义
- **SQLite** — 元数据持久化（交换机、队列、绑定信息）
- **zlib** — CRC32 校验（WAL 条目完整性）

### 目录结构

| 目录 | 作用 |
|------|------|
| `mqserver/` | 服务端：Broker、VirtualHost、路由引擎、消息存储、消费者管理 |
| `mqclient/` | 客户端 SDK：Connection、Channel、Consumer 封装 |
| `mqcommon/` | 公共模块：Logger、Helper、线程池、protobuf 定义 |
| `mqtihrd/` | 第三方库（muduo、protobuf） |

---

## 二、整体架构图

```
┌──────────────────────────────────────────────────────────────────┐
│                         Client (mqclient)                        │
│  ┌──────────┐   ┌──────────┐   ┌──────────┐                    │
│  │Connection│──▶│ Channel  │──▶│ Consumer │ (callback 处理消息)  │
│  └──────────┘   └──────────┘   └──────────┘                    │
│       │              │                                            │
│       │   TCP (ProtobufCodec)                                     │
│       ▼              ▼                                            │
│  ┌──────────┐   ┌──────────┐   ┌──────────────────────────┐      │
│  │Dispatcher│──▶│ Response │   │ consumeResponse → pool    │      │
│  └──────────┘   │ 处理      │   │ → Channel::consume       │      │
│                  └──────────┘   └──────────────────────────┘      │
└──────────────────────────────────────────────────────────────────┘
                              │
                          TCP/Protobuf
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────┐
│                   Server (mqserver/mq_broker.hpp)                 │
│                                                                   │
│  ┌──────────────────────────────────────────────────────────────┐ │
│  │  Server                                                      │ │
│  │  ├── EventLoop                    ← 1s 定时器触发过期检查    │ │
│  │  ├── ProtobufDispatcher           ← 请求派发                 │ │
│  │  ├── ProtobufCodec                ← 协议编解码               │ │
│  │  ├── VirtualHost                  ← 虚拟主机（核心）         │ │
│  │  ├── ConsumerManager              ← 消费者管理               │ │
│  │  ├── ConnectionManager            ← 连接管理                 │ │
│  │  └── ThreadPool                   ← 异步投递                 │ │
│  └──────────────────────────────────────────────────────────────┘ │
│                              │                                     │
│                              ▼                                     │
│  ┌──────────────────────────────────────────────────────────────┐ │
│  │  VirtualHost (mq_host.hpp)                                   │ │
│  │                                                               │ │
│  │  ├── ExchangeManager  ← SQLite持久化 → ExchangeMapper        │ │
│  │  │    交换机声明、删除、查找                                    │ │
│  │  │                                                             │ │
│  │  ├── MsgQueueManager  ← SQLite持久化 → MsgQueueMapper        │ │
│  │  │    队列声明、删除、查找                                      │ │
│  │  │                                                             │ │
│  │  ├── BindingManager   ← SQLite持久化 → BindingMapper         │ │
│  │  │    绑定/解绑、按交换机查询绑定                                │ │
│  │  │                                                             │ │
│  │  └── MessageManager   ← 分段文件+WAL持久化                     │ │
│  │        队列消息管理（核心）                                       │ │
│  │        ├── initQueueMessage / destroyQueueMessage               │ │
│  │        ├── insert / front / ack                                │ │
│  │        ├── expireMessages (TTL + ACK超时 + GC)                │ │
│  │        ├── updateDeliveryConsumer                              │ │
│  │        └── requeueByConsumer                                   │ │
│  │          ┌─────────────────────────────────────────────────┐  │ │
│  │          │  QueueMessage × N（每个队列一个实例）              │  │ │
│  │          │  ├── SegmentFileManager ← 消息持久化存储          │  │ │
│  │          │  ├── list _msgs          ← 待推送消息             │  │ │
│  │          │  └── map _waitack_msgs   ← 待确认消息 + 投递记录   │  │ │
│  │          └─────────────────────────────────────────────────┘  │ │
│  └──────────────────────────────────────────────────────────────┘ │
│                              │                                     │
│                              ▼                                     │
│  ┌──────────────────────────────────────────────────────────────┐ │
│  │  存储引擎结构 (SegmentFileManager)                            │ │
│  │  ┌─────────────────────────────────────────────────────────┐ │ │
│  │  │  data/<qname>/                                           │ │ │
│  │  │  ├── wal.log              ← WAL（CRC32校验）            │ │ │
│  │  │  ├── <qname>.seg.00000   ← 段文件 0（~64MB）           │ │ │
│  │  │  ├── <qname>.seg.00001   ← 段文件 1（自动轮转）        │ │ │
│  │  │  └── ...                                                │ │ │
│  │  └─────────────────────────────────────────────────────────┘ │ │
│  └──────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

## 三、数据流详解

### 3.1 消息发布流程

```
Client::basicPublish(交换机, 消息)
  → ProtobufCodec 序列化为 basicPublishRequest
  → TCP 发送到 Server
  → Server::onBasicPublish
    → Channel::basicPublish
      → VirtualHost::routeToExchange(exchange, bp, body)
        → ExchangeManager::selectExchange → 获取交换机
        → BindingManager::getExchangeBindings → 获取所有绑定的队列
        → 遍历绑定，Router::route 匹配 routing_key ↔ binding_key
          → Direct: 精确相等
          → Fanout: 全部匹配
          → Topic: 通配符模式匹配（DP算法）
        → MessageManager::insert(queue, bp, body)
          → QueueMessage::insert
            → 持久化消息: SegmentFileManager::insert (WAL + 段文件)
            → _msgs.push_back(msg) 加入内存队列
  → 异步投递: ThreadPool::push(Channel::consume)
    → 从队列取出消息 → 选择消费者 → 回调发送 basicConsumeResponse
```

### 3.2 消息消费流程

```
Client::basicConsume(consumer_tag, queue_name, auto_ack, callback)
  → Server 创建 Consumer 对象并注册到 QueueConsumer
  → 当消息投递时：

投递模式一：Server::deliverOne (timer 触发)
  VirtualHost::basicConsume(queue) → QueueMessage::front()
    → _msgs.pop_front() → 检查 TTL → 存入 _waitack_msgs
  ConsumerManager::choose(queue) → round-robin 选择消费者
  VirtualHost::updateDeliveryConsumer → 关联 consumer_tag
  Consumer::callback → 发送 basicConsumeResponse 到客户端
  if auto_ack → VirtualHost::basicAck → SegmentFileManager::ack

投递模式二：Channel::consume (publish 后立即异步投递)
  同上流程（在 ThreadPool 中执行）
```

### 3.3 ACK 超时重传流程

```
定时器 (1s) → expireMessages():
  ├── expireFront()        — 检查 TTL 过期 → DLX 路由
  ├── checkWaitackTimeout() — ACK超时检测（默认30s）
  │    ├── retry < max → _msgs.push_front(msg) (redelivered=true, retry_count++)
  │    └── retry ≥ max → DeadLetterCallback (DeadLetterReason::MAX_RETRIES_EXCEEDED)
  └── gc()                 — 段文件压缩（删除率>40%触发）
```

---

## 四、模块详解

### 4.1 交换机 (Exchange)

```cpp
struct Exchange {
    string name;
    ExchangeType type;   // DIRECT / FANOUT / TOPIC
    bool durable;
    bool auto_delete;
    map<string, string> args;
};
```

**ExchangeManager** 管理内存中的交换机映射：
- 声明时，若 `durable=true` 同时写入 SQLite
- 服务重启时从 SQLite `recovery()` 恢复所有持久化交换机
- 删除时连带删除相关绑定信息

### 4.2 队列 (Queue)

```cpp
struct MsgQueue {
    string name;
    bool durable, exclusive, auto_delete;
    map<string, string> args;
    
    // 从 args 中解析的配置:
    getDeadLetterExchange()    // x-dead-letter-exchange
    getDeadLetterRoutingKey()  // x-dead-letter-routing-key  
    getMessageTTL()            // x-message-ttl
    getMaxRetries()            // x-max-retries
};
```

同样通过 **Manager-Mapper** 模式管理，Mapper 负责 SQLite 读写，Manager 维护内存映射。

### 4.3 绑定 (Binding)

```cpp
struct Binding {
    string exchange_name;   // 交换机名称
    string msgqueue_name;   // 队列名称
    string binding_key;     // 绑定键（用于路由匹配）
};
```

**BindingMap** 是两层嵌套结构：
```
ExchangeName → QueueName → Binding
```
两层 map 而不是两层 vector 的原因：通过队列名直接删除绑定信息（`O(1)` 查找），删除队列时能快速清除所有关联绑定。

### 4.4 路由引擎 (Router)

Topic 模式匹配的核心算法是**二维 DP**（动态规划）：
- `dp[i][j]` 表示 routing_key 的前 j 个单词是否匹配 binding_key 的前 i 个单词
- `*` 匹配任意一个单词（从左上方继承）
- `#` 匹配零个或多个单词（从左上、左、上继承）
- Binding key 合法性校验：`*` 和 `#` 必须独立 -> 不能与其它字符连用，且不能连续出现

为什么用 DP 而不是递归回溯？减少回溯陷阱，时间复杂度 O(N×M)，可预测。

### 4.5 消息存储引擎 (SegmentFileManager)

#### 设计动机

**为什么不用单文件 + in-place 覆写？**

旧方案：单个 `.mqd` 文件，ACK 消息通过 in-place 覆写 `valid="0"` 标记，GC 时需要全文件读取 → 写临时文件 → rename。存在潜在 BUG：in-place 覆写在崩溃时可能损坏相邻消息。

**新方案：分段文件 + WAL**

```
WAL 条目格式: [CRC32(4B)][body_len(4B)][body]
  INSERT body: [0x01][protobuf payload]
  ACK   body: [0x02][msg_id string]

段文件格式: [msg_len(4B)][protobuf bytes][msg_len(4B)]...
```

**写路径：**
1. 写 WAL INSERT 条目（CRC32 校验，立即 flush）
2. 写段文件尾部（4KB buffered write）
3. 段满 64MB → 轮转（`rotateSegment`）

**ACK 路径：**
1. 写 WAL ACK 条目
2. 内存标记 `deleted=true`
3. **不修改段文件**（消除了旧方案的 in-place 覆写 BUG）

**恢复路径（`recovery`）：**
1. 按编号升序列出所有 `*.seg.*` 文件
2. 顺序扫描每个段文件，构建 `msg_id → SegIndexEntry` 索引
3. 回放 WAL：INSERT 补回缺失消息（WAL 写完但段文件未写完的兜底），ACK 标记删除
4. 从段文件加载有效消息到 `list<MessagePtr>`

**GC（垃圾回收）：**
- 由定时器触发，不再是 ACK 时同步触发（避免阻塞）
- 对每个**非活跃段**（非当前写入段）检查：消息数 ≥ 100 且删除率 > 40% → 压缩
- 压缩流程：有效消息 → 临时文件 → rename 覆盖原段

**为什么是 64MB 段大小？** 平衡 GC 粒度（64MB 单次 IO 压力可行）与文件数量（避免过多小文件）。

### 4.6 死信队列 (DLX)

当消息因以下原因无法正常消费时，自动路由到指定死信交换机：
- **TTL 过期** → `DeadLetterReason::TTL_EXPIRED`
- **ACK 超时达到最大重试次数** → `DeadLetterReason::MAX_RETRIES_EXCEEDED`

实现方式：
- `QueueMessage` 构造函数传入 `DeadLetterCallback`（通过 `weak_ptr<VirtualHost>` 安全回调）
- `VirtualHost::deadLetterPublish()` 从消息或队列 args 获取死信交换机配置
- 构造新 `BasicProperties` 保留 `dead_letter_reason`、`original_exchange`、`original_routing_key`
- 调用 `routeToExchange()` 路由到匹配的死信队列

这种设计将 DLX 逻辑与消息存储解耦：`QueueMessage` 不直接依赖 `VirtualHost`，只通过回调通知死信事件。

### 4.7 ACK 超时重传

`_waitack_msgs` 从 `map<string, MessagePtr>` 升级为 `map<string, DeliveryEntry>`：

```cpp
struct DeliveryEntry {
    MessagePtr msg;           // 消息指针
    uint64_t deliver_time;    // 投递时间戳
    string consumer_tag;      // 投递到的消费者
};
```

核心机制：
- **`front()`** 投递消息时记录 `deliver_time` 和 `consumer_tag`
- **`updateDeliveryConsumer()`** 在 basicConsume 后关联 consumer_tag
- **`requeueByConsumer()`** 消费者断线时遍历 `_waitack_msgs`，将匹配的消息重新入队头部，标记 `redelivered=true`
- **`checkWaitackTimeout()`** 定时检查超时消息，重试或转入 DLX

Channel 析构调用 `requeueConsumerMessages` 的时机：
为什么在析构里而不是连接断开时？因为 `ConnectionManager::delConnection` 先销毁所有 Channel，若在门外检查会漏。

### 4.8 消费者端去重

由于整个系统提供的是 **at-least-once** 投递语义（可能重复投递），消费者端的去重机制是可选但重要的补充。

#### 架构：两层防线

| 防线 | 组件 | 位置 | 持久性 | 速度 | 目的 |
|------|------|------|--------|------|------|
| 第一道 | `DedupHelper` | 客户端内存（mqcommon） | 非持久 | 极快 | 同进程内的快速去重 |
| 第二道 | 业务幂等 | 用户业务代码中 | 持久（DB） | 较慢 | 最终保障 |

**DedupHelper 设计：**
```cpp
bool tryProcess(msg_id, redelivered) {
    if (!redelivered) return true;  // 非重投消息，直接放行
    // 重投消息：检查是否已处理过
    if (in_set) return false;       // 重复
    insert_to_set;
    return true;
}
```

为什么只在 `redelivered=true` 才检查？因为首次投递的消息在正常情况下不会重复——检查所有消息会浪费 CPU。

**为什么 DedupHelper 不是最终保障？**
- 是**进程内内存集合**，进程崩溃则丢失全部状态
- 规模受限于内存（默认最大 10 万条）
- 同一条消息被不同客户端实例消费时无法去重

**业务幂等的实现思路（使用者自行实现）：**

```sql
-- 以 msg_id 作为唯一约束
CREATE TABLE processed_orders (
    msg_id VARCHAR(64) PRIMARY KEY,  -- 消息 ID 作为业务唯一键
    order_data TEXT,
    created_at TIMESTAMP
);

INSERT INTO processed_orders(msg_id, order_data) VALUES(?, ?);
-- 若违反唯一约束 → 重复消息，直接 ACK 忽略
```

**关键原则：不要求 DedupHelper 与业务数据库一致。** DedupHelper 只是性能优化层，崩溃不会丢数据（业务幂等兜底），这正是典型的"性能层 + 正确性层"分离模式。

---

## 五、设计模式分析

### 5.1 Manager-Mapper（仓库模式 / Repository Pattern）

所有元数据管理（Exchange、Queue、Binding）都遵循：

```
Manager（内存层）←→ Mapper（持久层）
  - 加锁保护并发                       - SQLite CRUD
  - 业务逻辑（校验、推导）                - SQL 语句封装
  - 服务重启时从 Mapper::recovery() 恢复  - 仅操作数据库
```

**优点：**
- 关注点分离：Manager 处理并发和业务，Mapper 处理 SQL
- 测试隔离：可 mock Mapper 接口测试 Manager 逻辑
- 切换存储层只需替换 Mapper

**缺点：**
- 读写路径多一次函数调用
- 内存与数据库的一致性需要自行维护（当前通过 Manager 加锁保证）

### 5.2 Dispatcher + Callback（观察者模式 / Observer Pattern）

ProtobufDispatcher 注册多种请求类型的回调函数：
```cpp
_dispatcher.registerMessageCallback<declareExchangeRequest>(handler1);
_dispatcher.registerMessageCallback<basicPublishRequest>(handler2);
// ...
```

收到消息时通过 `ProtobufCodec` 反序列化，再派发到对应的处理函数。这是 muduo 中 protobuf 编程的标准模式。

### 5.3 RAII（资源获取即初始化）

- `WriteBuffer`：构造函数初始化缓冲区，析构函数自动关闭文件
- `unique_lock<std::mutex>`：离开作用域自动释放锁
- `SegmentFileManager`：析构时关闭 WAL 和段文件

### 5.4 回调 + 弱引用（Callback + weak_ptr）

`QueueMessage` 持有 `DeadLetterCallback`（std::function），这个回调内部捕获 `shared_from_this()` 的 `weak_ptr`：

```cpp
_mmp->setDeadLetterCallback([this](MessagePtr msg, const std::string &qname) {
    msg->mutable_payload()->mutable_properties()->set_dead_letter_reason(...);
    this->deadLetterPublish(msg, qname, "", "");
});
```

这里 `this` 实际上就是 `VirtualHost*`（由 `enable_shared_from_this` 支撑），回调在 `QueueMessage` 内部被触发时 `VirtualHost` 可能已经销毁，但因为消息存储与路由解耦，队列自身仍然可以正常完成 ACK 等操作。如果 `VirtualHost` 已析构，`shared_from_this` 会抛出 `bad_weak_ptr`，保证不会出现垂悬指针。

### 5.5 轮转选择（Round-Robin）

`QueueConsumer::choose()` 内部通过 `_rr_seq % _consumers.size()` 做消费者轮转负载均衡。实现简单，不保证严格的公平性但足以应对大多数场景。

---

## 六、消息可靠性保证

| 保证级别 | 机制 | 实现位置 |
|---------|------|---------|
| **消息不丢**（持久化消息） | WAL + 段文件 + CRC32 校验 + 恢复流程 | `SegmentFileManager` |
| **消息不重复确认** | `_waitack_msgs` 中 ACK 后即删除 | `QueueMessage::remove` |
| **至少一次投递**（at-least-once） | ACK 超时重传 + 断线重投 | `QueueMessage` |
| **消息不无限堆积** | 达到最大重试次数 → 死信路由 | `checkWaitackTimeout` + `DeadLetterCallback` |
| **消费者幂等**（可选） | DedupHelper（内存）+ 业务幂等（持久） | 客户端 |

### 持久化写入流程

```
WAL INSERT (CRC32) → flush()
  ↓ 如果崩溃：恢复时通过 WAL 可以发现写入过但段文件丢失的消息
段文件追加 (4KB缓冲) → flush()
  ↓
更新内存索引
```

### 恢复时的容错

1. WAL 条目完整写入 → 段文件部分写入 → 恢复时补齐
2. WAL 条目 CRC 校验失败 → 跳过 （WAL 写了一半崩溃）
3. 段文件末尾不完整 → 跳过 （段文件写了一半崩溃）

所有这三种情况都不会导致消息丢失或数据损坏。

---

## 七、并发模型

### 服务端

```
主线程 EventLoop
  ├── TCP 连接事件（muduo 管理）
  ├── ProtobufCodec 反序列化
  ├── ProtobufDispatcher 派发
  ├── 业务处理（在当前 EventLoop 线程执行）
  └── 1s 定时器 → expireMessages

ThreadPool (1个线程)
  └── 异步投递任务（deliverOne / Channel::consume）
```

为什么投递要异步？`basicPublish` 的响应返回客户端后，投递具体消费者不应该阻塞发布流程。投递失败也不应该影响消息已入队的确定性。

### 客户端

```
EventLoopThread (IO线程)
  └── 接收服务端推送的 basicConsumeResponse

ThreadPool (异步线程)
  └── 处理消息回调（业务逻辑）
```

为什么客户端也要线程池？防止业务回调阻塞后续消息接收，因为 muduo 的 `TcpClient` 收到消息后会在 IO 线程中处理。

### 锁粒度

每个 `QueueMessage` 有自己的 `_mutex`，`MessageManager` 也有自己的 `_mutex`。采用**双层锁策略**：
- 外层锁（MessageManager）保护查找 `QueueMessage` 指针
- 内层锁（QueueMessage）保护具体的消息队列操作

这种设计避免了全局大锁，不同队列可以并发操作。

---

## 八、亮点与难点

### 8.1 技术亮点

1. **Topic 路由的 DP 算法**：`*` 匹配一个单词、`#` 匹配零或多个单词，通过 DP 在 O(N×M) 内完成模式匹配，避免了递归回溯的指数级退化

2. **分段文件 + WAL 存储引擎**：用 CRC32 校验保证 WAL 条目完整性，段文件自动轮转 + 后台 GC 压缩，避免全文件 GC 的长时间阻塞

3. **ACK 超时精确检测**：DeliveryEntry 记录投递时间戳，`checkWaitackTimeout` 通过 `now - deliver_time > timeout_ms` 判定超时，不受定时器周期性执行的时间抖动影响

4. **断线自动重投**：Channel 析构函数触发 `requeueConsumerMessages`，不需要额外的连接检测机制

5. **死信链式路由**：DLX 消息投递走 `routeToExchange`，它自身仍然可以配置死信交换机，形成链式路由

### 8.2 实现难点

1. **`_waitack_msgs` 的类型升级**：从 `MessagePtr` 到 `DeliveryEntry` 的后向兼容。`remove` 方法中原有 `it->second` 是消息指针，升级后变成 `it->second.msg`，需要逐处修改

2. **恢复流程的顺序依赖**：必须先扫描段文件建立索引，再回放 WAL。顺序颠倒会导致 WAL 中的 ACK 条目找不到对应消息而误判

3. **GC 期间的并发安全**：`compactSegment` 重写段文件时会修改索引偏移，如果同时有 `insert` 往该段追加数据，偏移会错乱。因此 GC 只压缩**非活跃段**（非当前写入段）

4. **WriteBuffer 的边界条件**：4KB 缓冲 + 超大写入（超过 4KB）直接写文件的直写逻辑，需要保证 `_pos + len > _capacity` 的语义正确，先 flush 再判断是否直写

5. **Topic 绑定键合法性校验**：`*` 和 `#` 不能与其它字符拼接（如 `news.*` 合法，`news*` 非法），不能连续出现（`#.*` 非法）。校验规则需要在文档和维护中保留清晰说明

### 8.3 当前架构的局限性

1. **线程池只有 1 个线程**：异步投递实际是串行执行，高并发下消费者投递会排队
2. **没有磁盘容量管理**：WAL 只追加不截断，GC 只处理段文件不处理 WAL。WAL 文件会随运行时间无限增长
3. **没有集群支持**：单机架构，不支持分布式部署
4. **没有流量控制**：生产者速度超过消费者时，内存中 `_msgs` 链表会无限增长
5. **DedupHelper 默认最大 10 万条**：超过上限后新消息无法去重，依赖业务幂等兜底

---

## 九、关键决策记录

### 为什么元数据库用 SQLite，消息存储用文件？

- **元数据**（交换机、队列、绑定）：量小（几十到几百条），字段结构化，需要事务保证一致性 → SQLite 天然合适
- **消息数据**：量大且持续增长，需要分段管理和按序访问，SQLite 的单文件 B-Tree 在几十 GB 场景下性能会急剧退化 → 自定义文件格式更合适

### 为什么 ACK 不直接删除段文件中的内容？

段文件是 append-only 顺序写入，in-place 删除（覆写）在崩溃时可能破坏相邻消息。将 ACK 设计为 **WAL 日志 + 内存标记**，段文件的清理由后台 GC 在安全时刻完成。这是典型 **LSM-Tree 思想**的简化实现。

### 为什么用 weak_ptr 回调做死信转发而不是直接依赖？

`QueueMessage` 若直接持有 `VirtualHost` 的 `shared_ptr` 会形成循环引用（`VirtualHost → MessageManager → QueueMessage → VirtualHost`）。通过 `weak_ptr` 回调断开循环，同时保留了 `VirtualHost` 存活时正常转发、销毁时安全退出的特性。

### 为什么 `redelivered` 是 protobuf 的 optional bool 而不是在传输层标记？

protobuf 的 `optional` 字段在序列化时不会占用空间（不传 `false`），因此首次投递的消息 wire format 中不会有 `redelivered` 字段。仅当 `redelivered=true` 时才会序列化并传输，零额外开销。

---

## 十、快速使用示例

### 服务端启动

```bash
cd mqserver && make && ./mqserver
```

### 发布消息

```bash
cd mqclient && make && ./publish_client
```

### 消费消息

```bash
cd mqclient && ./consume_client queue1
```

### DLX 测试（死信队列）

```bash
cd mqclient && ./dlx_test
```
