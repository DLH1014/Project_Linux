# 高性能 HTTP/HTTPS 服务器项目总结

---

## 一、项目背景

本项目是基于 Reactor 模型的高性能 C++ HTTP/HTTPS 服务器，参照 muduo 网络库的设计思想，从零实现了一个可运行的 Web 服务器。项目不依赖任何第三方网络库（除 OpenSSL 和 zlib 外），完整涵盖了网络编程的关键技术点。

### 开发目的
- 深入理解 Linux 下高性能网络编程的核心技术（epoll、Reactor、非阻塞 IO）
- 掌握 C++ 服务端开发的常见设计模式和工程实践
- 构建一个功能完整、可演示的简历项目，展示对网络编程、并发编程和系统调用的理解

### 核心功能
- HTTP/1.1 协议解析（支持 GET/POST/PUT/DELETE）
- HTTPS 支持（OpenSSL TLS 1.2+）
- 静态资源服务 + 动态路由
- 连接管理（Keep-Alive + 主动探测保活）
- Gzip 压缩传输
- Sendfile 零拷贝文件发送
- Range 请求 / 分片下载（206 Partial Content）
- 请求体大小限制（413 校验）
- 集中式配置系统
- 优雅关闭（Graceful Shutdown）
- 连接数限制

---

## 二、整体架构设计

### 2.1 架构图

```
┌─────────────────────────────────────────────────┐
│                   HttpServer                      │
│  (路由分发 / Gzip压缩 / Sendfile / KeepAlive)     │
├─────────────────────────────────────────────────┤
│                   TcpServer                       │
│  (连接管理 / 连接数限制 / 线程池 / TCP Keepalive) │
├──────────────────┬──────────────────────────────┤
│   Acceptor       │     LoopThreadPool            │
│  (监听新连接)    │  (多线程 EventLoop 池)         │
├──────────────────┴──────────────────────────────┤
│               EventLoop                           │
│  (Reactor 核心: epoll_wait + 任务队列)            │
├─────────────────────────────────────────────────┤
│   Poller(epoll)    │   TimerWheel               │
│   Channel          │   Buffer                   │
│   Connection       │   Socket                   │
└─────────────────────────────────────────────────┘
```

### 2.2 Reactor 模式详解

采用 **one loop per thread** 的 Reactor 模型：

- **主 Reactor（BaseLoop）**：负责监听新连接，通过 Acceptor 接收后分发给子 Reactor
- **从 Reactor（LoopThreadPool）**：每个线程运行一个独立的 EventLoop，负责处理已建立连接的 IO 事件
- **事件驱动**：EventLoop 的核心是 `epoll_wait` → 分发事件 → 执行业务 → 执行任务队列

```
主线程:    BaseLoop → Acceptor → accept() → 分发给子Loop
工作线程1: SubLoop1 → epoll_wait → HandleRead/Write → 业务处理
工作线程2: SubLoop2 → epoll_wait → HandleRead/Write → 业务处理
工作线程3: SubLoop3 → epoll_wait → HandleRead/Write → 业务处理
```

### 2.3 模块划分

| 模块 | 文件 | 职责 |
|------|------|------|
| 网络核心 | total_server.hpp | EventLoop / Poller / Channel / Connection / TimerWheel |
| HTTP 协议 | total_http.hpp | HttpRequest / HttpResponse / HttpContext / HttpServer |
| SSL 封装 | ssl_wrapper.hpp | SslContext(单例) / SslWrapper |
| 配置系统 | config.hpp | ServerConfig (key=value 解析) |
| 压缩模块 | compressor.hpp | GzipCompressor (zlib 封装) |
| 日志系统 | Logger.hpp | 策略模式日志（控制台/文件） |
| 互斥锁 | Mutex.hpp | RAII 风格 Mutex 封装 |
| 启动入口 | main.cc | 初始化、信号注册、路由、启动 |

---

## 三、设计模式选择与原因

### 3.1 Reactor 模式（而非 Proactor）

**选择**：Reactor（事件通知 → 应用处理）

**原因**：
- Linux 下 epoll 是原生的事件就绪通知机制，天然适合 Reactor
- Proactor 需要模拟异步操作（如用线程池 + 同步 IO），增加复杂度
- Reactor 模式在非阻塞 IO 下配合 epoll 性能最优

### 3.2 单例模式（SSL Context）

**位置**：`ssl_wrapper.hpp` — `SslContext`

**选择原因**：
- SSL 全局上下文（证书、加密套件、算法）在进程中只需一份
- 使用 C++11 的 Meyer's Singleton（函数局部 static 变量），线程安全由标准库保证，无需加锁

### 3.3 策略模式（日志系统）

**位置**：`Logger.hpp`

**选择原因**：
- 支持多种日志输出方式（控制台 / 文件）
- 运行时可切换策略，通过 `std::unique_ptr<LogStrategy>` 实现多态
- 方便扩展新的日志目标（如网络日志）

### 3.4 RAII（资源获取即初始化）

**广泛应用在**：
- `MutexGuard` — 构造函数加锁，析构函数解锁，避免忘记解锁
- `Socket` — 析构时自动 `close(fd)`
- `SslWrapper` — 析构时自动调用 `SSL_shutdown` + `SSL_free`
- `Channel` — 与 EventLoop 绑定，Removed 时自动处理

### 3.5 Any 类型（类型擦除）

**位置**：`total_server.hpp` — `Any` 类

**选择原因**：
- Connection 需要存储"任意类型"的协议上下文（HTTP 上下文等）
- 类似于 `std::any`（C++17），但项目使用 C++11，因此自行实现
- 基于"基类指针 + 模板派生类"的 type erasure 手法

### 3.6 shared_from_this（定时器生命周期管理）

**位置**：`Connection` 继承 `std::enable_shared_from_this<Connection>`

**选择原因**：
- 定时器回调执行时，Connection 可能已被释放，使用 shared_ptr 延长生命周期
- 避免裸 this 被传入异步回调导致的 use-after-free

---

## 四、项目亮点与难点

### 4.1 亮点

#### 4.1.1 完整的多级超时保活体系

项目实现了业界领先的三级连接保活机制：

```
第1级：TCP Keepalive（传输层）
  → 内核维护，60s 空闲 → 每 10s 探测 → 3 次失败断开
  → 零开销，不消耗应用层资源

第2级：应用层 Keep-Alive 定时器（HTTP 层）
  → 响应发送后启动定时器（默认 5s）
  → 新建请求到达时取消，形成"请求到达 → 响应 → 等待 → 超时释放"的循环
  → 代码实现：SetKeepaliveTimerInLoop / CancelKeepaliveTimerInLoop

第3级：主动探测保活（应用层）
  → 保活定时器到期后不直接释放，发送 \r\n 探测包
  → 收到任何数据 → 重置为 IDLE（Pong 检测）
  → 多次超时 → 释放连接
  → 状态机：IDLE → WAITING_PONG → (收到数据) → IDLE
                             → (超时重试) → WAITING_PONG
                             → (超过最大次数) → RELEASE
```

三个定时器互不干扰，通过位运算确保定时器 ID 唯一：

| 定时器类型 | ID 计算 | 位图 |
|-----------|---------|------|
| 非活跃释放 | `_conn_id` | `0xxx...` |
| 保活超时 | `_conn_id \| (1ULL << 63)` | `1xxx...` |
| 探测超时 | `_conn_id \| (1ULL << 62)` | `01xx...` |

#### 4.1.2 零拷贝文件发送（Sendfile）

- 大文件（静态资源）不经过用户空间，直接从内核页缓存（PageCache）拷贝到网卡
- 配合 Range 请求支持分片下载，实现断点续传
- 与 Gzip 压缩智能协作：可压缩的内容回退到普通模式

#### 4.1.3 线程安全的定时器操作

所有对 TimerWheel 的操作都通过 `RunInLoop` 转发到 EventLoop 所在线程，避免了加锁：

```cpp
void TimerWheel::TimerAdd(uint64_t id, uint32_t delay, const TaskFunc &cb) {
    _loop->RunInLoop(std::bind(&TimerWheel::TimerAddInLoop, this, id, delay, cb));
}
```

#### 4.1.4 优雅关闭机制

- 使用 `signalfd` 将 POSIX 信号（SIGINT/SIGTERM）转换为 IO 事件
- 收到信号 → `EventLoop::Stop()` → `_stop = true` → eventfd 唤醒 epoll → 循环退出
- 线程池中所有 EventLoop 依次停止，保证资源完全清理

### 4.2 难点与解决方案

#### 难点 1：定时器 Wheel 的析构顺序问题

**问题**：`TimerWheel` 中 `_timers` 和 `_wheel` 的声明顺序导致 use-after-free。

**根源**：C++ 以声明的逆序销毁成员。`_wheel` 存的是 `shared_ptr<TimerTask>`，`_timers` 存的是 `weak_ptr<TimerTask>`。`_wheel` 先销毁时触发 `TimerTask` 析构，而 `TimerTask` 析构中调用 `_release` 回调需要访问 `_timers`（通过 `RemoveTimer`），但此时 `_timers` 已被销毁。

**解决**：将 `_timers` 声明在 `_wheel` **之前**，确保 `_timers` 在 `_wheel` 之后被销毁。这是一次解决问题的正确做法（用户明确指出不应修改编译选项绕过去）。

#### 难点 2：定时器 Use-After-Free

**问题**：保活和探测定时器回调中捕获了 `this` 裸指针，定时器触发时 Connection 可能已被释放。

**解决**：改用 `shared_from_this()` 捕获 `shared_ptr`：
```cpp
// 错误：捕获裸指针
_loop->TimerAdd(_keepalive_timer_id, _keepalive_timeout,
    std::bind(&Connection::Release, this));

// 正确：捕获 shared_ptr，延长 Connection 生命周期
auto self = shared_from_this();
_loop->TimerAdd(_keepalive_timer_id, _keepalive_timeout,
    [self]() { self->OnKeepaliveTimeoutInLoop(); });
```

#### 难点 3：SO_REUSEADDR 设置时机

**问题**：单测中后一个用例的 `CreateServer` 因为端口处于 `TIME_WAIT` 状态而 `bind()` 失败。

**原因**：`ReuseAddress()` 在 `Bind()` 之后调用，但 `SO_REUSEADDR` 必须在 `bind()` **之前** 设置才有效。

**解决**：在 `CreateServer()` 中将 `ReuseAddress()` 移到 `Bind()` 之前。

#### 难点 4：非阻塞 connect 的探测检测

**问题**：测试中客户端使用非阻塞 `connect()` 后立即 `send()` 可能失败，因为连接尚未建立完成。

**解决**：在 `ConnectClient()` 中使用 `select()` 等待套接字可写（表示连接完成），再检查 `SO_ERROR` 确认连接真正建立。

#### 难点 5：连接关闭检测

**问题**：TCP 协议栈在收到 FIN 后仍可发送数据（`send()` 返回成功），导致测试无法通过 `send()` 检测连接已被关闭。

**解决**：改为使用 `recv()` 检测关闭——收到 FIN 后 `recv()` 返回 0（EOF），收到 RST 后返回 -1。

---

## 五、性能优化点及优化思路

### 5.1 零拷贝（Sendfile）

**优化前**：
```
磁盘 → 内核缓冲区 → 用户缓冲区(HTTP body) → 内核缓冲区(Socket buffer) → 网卡
```

**优化后**：
```
磁盘 → 内核缓冲区(PageCache) → 网卡
```

`sendfile()` 直接在内核空间中完成数据拷贝，避免了两次用户态与内核态之间的数据复制（DMA copy 仍有一次，但这是硬件级的）。对大型静态文件效果尤其显著。

### 5.2 Gzip 压缩智能决策

**优化点**：
- 仅对文本类 MIME（text/*、application/json、application/javascript 等）进行压缩
- 仅在 body 大小超过阈值（默认 1KB）时压缩，避免小数据压缩产生负收益
- 仅在客户端支持（`Accept-Encoding: gzip`）时压缩
- 启用 sendfile 时与 gzip 互斥：如果数据需要压缩，回退到普通模式先压缩再发送

**优化思路**：压缩是 CPU 密集型操作，不做"无效压缩"。按文件类型、大小、客户端能力三个维度过滤。

### 5.3 Buffer 空间管理

**优化点**：
- `EnsureWriteSpace()` 实现"移动数据" vs "扩容"的智能选择
- 当尾部空闲空间不足但头部空闲空间充足时，将已有数据移到头部，避免频繁内存分配
- 仅在总体空间都不足时才扩容

```cpp
if (len <= TailIdleSize() + HeadIdleSize()) {
    // 移动数据到头部，避免扩容
    std::copy(ReadPosition(), ReadPosition() + rsz, Begin());
} else {
    // 总体空间不足，扩容
    _buffer.resize(_writer_idx + len);
}
```

### 5.4 线程池 + 事件循环

**优化思路**：
- 使用 `LoopThreadPool` 管理多个 EventLoop 线程，默认 3 个工作线程
- 新的连接通过 `Round-Robin` 策略分发到工作线程，保证负载均衡
- 每个线程独立运行 `epoll_wait`，减少锁竞争——这是 muduo 架构的核心优势

### 5.5 TimerWheel（时间轮定时器）

**选择动机**：
- 传统定时器（有序链表/红黑树/最小堆）的插入/删除复杂度为 O(log n) 或 O(n)
- 时间轮定时器将复杂度降低到 **O(1)**
- 本项目使用 60 格、每格 1 秒的时间轮，覆盖最长 60 秒的定时任务

**工作方式**：
```
_tick 每秒 +1，_wheel[_tick].clear() 释放该格的 shared_ptr
添加定时器：放到 (_tick + delay) % 60 位置
刷新定时器：lock weak_ptr 重新放入新位置
取消定时器：标记 _canceled = true，析构时不执行回调
```

**亮点设计**：使用 `shared_ptr` + `weak_ptr` 生命周期管理：
- `_wheel` 中存 `shared_ptr` — 持有定时器对象
- `_timers` 中存 `weak_ptr` — 用于查找但不延长生命周期
- 刷新操作：lock weak_ptr 获取 shared_ptr，放入新的格子，原格子的 shared_ptr 被 clear，但对象不会释放

### 5.6 eventfd 实现线程唤醒

**选择动机**：
- 传统 pipe 的读写需要两个 fd，且 pipe 的缓冲区管理开销大
- eventfd 是 Linux 2.6.27+ 专为事件通知设计的轻量机制
- 只需一个 fd，内核维护 64 位计数器，极小开销

---

## 六、关键设计决策 Q&A（面试高频）

### Q1：为什么选择 Reactor 模式而不是多线程阻塞式？

**参考回答**：
阻塞式 IO + 多线程（一个连接一个线程）在 C10K 场景下面临巨大问题：
1. 线程创建开销大（默认栈 8MB），10000 个连接不能创建 10000 个线程
2. 线程上下文切换成本高（cache miss、TLB miss）
3. 同步复杂度高

Reactor 模式通过事件驱动 + 非阻塞 IO，少量线程处理大量连接：
- 一个线程可管理成千上万个连接（epoll 是 O(1) 复杂度）
- 工作线程数通常等于 CPU 核心数，没有过高的上下文切换
- 采用事件模型，代码逻辑清晰

### Q2：epoll 相比于 select/poll 的优势？

**参考回答**：
1. **O(1) 复杂度**：select/poll 每次需要传递所有 fd，内核遍历全部 fd，复杂度 O(n)；epoll 只返回就绪的 fd，复杂度 O(1)
2. **无需重复注册**：select/poll 每次调用都需要重新传入 fd 集合；epoll 通过 epoll_ctl 注册一次，之后 epoll_wait 不需要重复传入
3. **无上限限制**：select 受 FD_SETSIZE 限制（默认为 1024），epoll 上限为系统最大文件描述符数
4. **性能不随连接数增加而下降**：select/poll 在连接数增多时性能急剧下降

### Q3：定时器为什么选择时间轮而不是最小堆？

**参考回答**：
- 最小堆插入 O(log n)，时间轮插入 O(1)
- HTTP 短连接的定时器特点是"创建多、超时短、无序"，时间轮非常适合
- 本项目的超时粒度是秒级，60 格足够覆盖（最大超时 60s），浪费空间也很小
- 如果需要更高精度（毫秒级），可以增加格数或使用层级时间轮

### Q4：Connection 的生命周期是怎么管理的？

**参考回答**：
1. 采用 `shared_ptr` 管理，`TcpServer::_conns` 中保存所有连接的 `shared_ptr`
2. 事件回调中通过 `shared_from_this()` 获取 `shared_ptr`，确保异步操作期间对象不会被释放
3. 定时器回调同样使用 `shared_from_this()` 捕获，延长生命周期
4. 连接关闭时：先从 `_conns` 中 `erase`（释放一个引用），事件循环中所有捕获的 `shared_ptr` 都释放后，Connection 自动析构
5. 不会出现"连接已释放但回调还在执行"的情况

### Q5：HTTPS 的实现原理？

**参考回答**：
- 使用 OpenSSL 库封装 SSL/TLS 协议
- **SslContext（单例）**：全局共享证书、私钥和加密配置，禁用 SSLv2/SSLv3，最低 TLS 1.2
- **SslWrapper（每连接）**：封装 SSL 握手和解密/加密，非阻塞模式通过 `SSL_ERROR_WANT_READ/WRITE` 处理
- 握手过程集成到 Reactor 中：
  - 连接建立后进入 `SSL_HANDSHAKING` 状态
  - 同时监控读写事件，`HandleRead`/`HandleWrite` 中都尝试握手
  - OpenSSL 内部状态机会通过 `SSL_ERROR_WANT_READ/WRITE` 告知需要等待的事件类型
  - 握手完成后进入 `CONNECTED` 状态，恢复正常读写

### Q6：Keep-Alive 和主动探测的设计思路？

**参考回答**：
背景：HTTP 长连接中，如果客户端长期空闲（如 IM 客户端挂机），服务端应该怎么办？
- 方案一（原有）：保活超时直接断连 — 简单粗暴，但客户端下次请求需要重新建连
- 方案二（主动探测）：超时前发送探测包，客户端响应则保持连接

我实现了三层保活体系：
1. **TCP Keepalive**（传输层，内核维护，零开销）
2. **HTTP Keep-Alive 定时器**（应用层，响应后启动，新请求取消）
3. **主动探测保活**（应用层，定时器到期后发送 `\r\n`，等待响应）

三层的超时时间是递减的：
- TCP keepalive 空闲检测默认 60s
- HTTP keepalive 超时默认 5s
- 主动探测间隔 2s，最多重试 3 次

### Q7：多线程下定时器操作如何保证线程安全？

**参考回答**：
关键原则：**定时器的所有操作都在 EventLoop 线程中执行，外部线程通过 `RunInLoop` 或 `QueueInLoop` 将操作转发过去**。

```cpp
void TimerWheel::TimerAdd(uint64_t id, uint32_t delay, const TaskFunc &cb) {
    _loop->RunInLoop(std::bind(&TimerWheel::TimerAddInLoop, this, id, delay, cb));
}
```

- 如果调用方恰好在 EventLoop 线程中，直接执行（避开了锁）
- 如果在其他线程，将操作包装为 task 压入 EventLoop 的任务队列，通过 eventfd 唤醒 epoll_wait

这样完全避免了在 TimerWheel 内部加锁，既保证了性能也保证了线程安全。

### Q8：如果大量连接同时超时，TimerWheel 怎么工作的？

**参考回答**：
TimerWheel 采用"清空整格"的方式处理超时：
```cpp
void RunTimerTask() {
    _tick = (_tick + 1) % _capacity;
    _wheel[_tick].clear();  // 释放整格的所有 shared_ptr
}
```
- 每秒钟 `timerfd` 触发一次，`_tick` 前进一格
- 该格的所有 `shared_ptr<TimerTask>` 被释放
- 如果某个 TimerTask 之前被 `Cancel()` 标记了，析构时不会执行回调
- `TimerTask` 析构时会调用 `_release` 回调清理 `_timers` 中的 `weak_ptr`

这种方式使得**批量超时处理的复杂度是 O(1)**，即无论这一格有多少个任务，`clear()` 操作都是常数时间。对比最小堆需要依次 pop 所有超时节点（O(k log n)），这在大量超时场景下效率更高。

### Q9：发送数据的流程（从业务处理到网卡）？

**参考回答**：
```
业务处理 → 组织响应 → conn->Send() → QueueInLoop → SendInLoop → 
    _out_buffer.WriteBufferAndPush → EnableWrite → epoll_wait 触发 → 
    HandleWrite → NonBlockSend 发送 → 全部发完 → DisableWrite
```

对于大文件（开启 sendfile）：
```
FileHandler → 设置 _use_sendfile → SendFileInLoop → 
    _out_buffer 写 HTTP 头 + 设置 sendfile_info → 
    HandleWrite → 先发 HTTP 头 → sendfile 发文件体 → 发完关闭
```

`SendFileInLoop` 的线程安全：数据通过 `conn->Send("headers...")` 写入 `_out_buffer`，再通过 `EnableWrite()` 注册写事件，最终在 EventLoop 线程的 `HandleWrite()` 中完成实际发送。

---

## 七、Gtest 测试框架说明

项目使用 Google Test 框架进行单元测试和集成测试，覆盖了 11 个测试用例（5 个测试套件）：

| 测试套件 | 用例 | 说明 |
|---------|------|------|
| BufferTest | WriteAndRead / WriteLargeData | Buffer 读写基本功能与大数据 |
| ProbeStatuTest | EnumValues | 枚举值校验 |
| HttpParseTest | GetWithKeepalive / PostWithClose / BadRequest | HTTP 请求解析正确性 |
| ProbeIntegrationTest | BasicRequest / ProbingKeepsAlive / ProbingTimeoutReleases / MultipleRequests | 完整主动探测流程验证 |
| KeepaliveFallbackTest | KeepaliveTimeoutReleases | 未启用探测时原行为不变 |

测试亮点：
- 单测 + 集成测试分离，既有纯逻辑校验也有真实 socket 交互
- 使用 `fork()` 风格的测试服务器（后台线程启动，主线程测试）
- 超时和探测逻辑用真实时间等待（sleep + recv），验证完整的定时器行为

---

## 八、编译与运行

```bash
# 编译 HTTPS 服务器（默认）
make https_server

# 编译 HTTP 服务器（无 SSL）
make http_server

# 运行 gtest
make test

# 运行服务器
./https_server        # 加载 server.conf
./https_server my.conf  # 使用自定义配置文件

# 测试
curl http://localhost:8085/hello
curl -k https://localhost:8443/hello
```

---

## 九、项目优化 TODO（可展开说明）

1. **HTTP/2 支持**：基于 TLS-ALPN 协商升级协议
2. **连接池复用**：客户端侧连接池，减少短连接建连开销
3. **异步日志**：当前日志为同步写入，高并发下可能成为瓶颈，可改为双缓冲异步日志（muduo 的经典设计）
4. **内存池**：Connection、Buffer 等高频对象可使用对象池减少动态分配
5. **Level Trigger 变 Edge Trigger**：当前使用 LT，可改为 ET + 一次性读取所有数据，减少 epoll 事件触发次数
6. **RAG 可观测性**：接入 Prometheus 指标暴露 QPS、延迟、连接数等

---

> 本文档由 Claude Code 基于项目源码生成。
