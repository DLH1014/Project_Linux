# muduo 项目面试题与答案解析

## 背景

基于 Reactor 模型的 C++ HTTP/HTTPS 高性能服务器，实现了 epoll 事件驱动、非阻塞 I/O、多线程 EventLoop（one loop per thread）、时间轮定时器、HTTP 协议解析、SSL/TLS、gzip 压缩、sendfile 零拷贝、HTTP keep-alive、Range 请求、条件请求（ETag / Last-Modified）等核心功能。支持业务线程池异步处理。

---

## 第1题：Reactor 线程模型

### 题目

项目采用了"one loop per thread"的 Reactor 模型——主 Reactor 负责 accept 新连接，多个子 Reactor 负责已建立连接的 I/O 事件处理，通过轮询分配新连接到子 Reactor。

1. 这种"主从 Reactor"模型和"单 Reactor + 业务线程池"相比，各自的适用场景？
2. 轮询分配新连接是最优策略吗？子 Reactor 负载不均衡怎么办？
3. 如果将 accept 也分散到多个线程，需要开启什么 socket 选项？可能引入什么问题？

### 答案

**1. 主从 Reactor vs 单 Reactor + 业务线程池**

单 Reactor + 业务线程池：单个线程跑 epoll_wait，所有 I/O 事件（读、写、accept）在同一个线程处理，业务逻辑抛到线程池。优点是实现简单、无锁。缺点是单个线程处理数万连接的 I/O 事件会成为瓶颈——数据搬入/搬出 socket 这一步串行在 Reactor 线程。

主从 Reactor：主 Reactor 只做 accept，通过 round-robin 分配新连接到子 Reactor，每个连接固定在一个子 Reactor 处理。优势是 I/O 事件处理并行度随子 Reactor 数量线性扩展，每个连接的状态局部化无需加锁。

适用场景：单 Reactor 适合连接数较少、I/O 非瓶颈的服务（如内部 RPC 短连接）；主从 Reactor 是工业级高并发服务器的标配（Nginx、Netty、muduo 均采用此架构）。

**2. 子 Reactor 负载不均衡**

Round-robin 只保证数量均衡，不保证负载均衡。一个做大文件下载的连接和空闲 keep-alive 连接，负载天差地别。

改进方向：
- 懒绑定（lazy binding）：accept 后先不分配，等到第一个数据包到来时再分配到最空闲的子 Reactor
- 动态迁移（rebalancing）：定期收集负载统计，将重载连接迁移到空闲 Reactor（代价较高，涉及 fd 跨 epoll 实例转移）
- 海量连接下大数定律会收敛到相对均匀，所以 round-robin 在生产中也能工作

**3. 多线程 accept 与 SO_REUSEPORT**

Linux 3.9+ 支持 SO_REUSEPORT：多个 socket 监听同一端口，内核按四元组哈希分配连接。好处是彻底避免 single-acceptor 瓶颈，每个线程有自己的 accept 队列，无锁竞争。

代价：
- 哈希分发不可控，短连接场景可能倾斜
- 单个 listen socket 故障时该线程上的连接全部丢失，故障域扩大
- 需要额外防护（如 SO_ATTACH_FILTER）应对恶意哈希碰撞攻击

---

## 第2题：Buffer 的内存管理

### 题目

网络库的 Buffer 设计需要在性能和内存之间权衡。

1. 为什么通常不直接用 std::string 或 std::vector 做缓冲区？
2. 尾部空间不足但头部有大量空闲时：数据搬迁 vs 扩容，怎么选？
3. 如何设计零拷贝的 Buffer？

### 答案

**1. 为什么不用 std::string / std::vector**

std::string 语义是字符串，对二进制数据虽能存但 '\\0' 处理不自然。两者都没有"推进读指针"的概念——丢弃已读数据需要 `erase` 整体前移，O(n)。

网络库 Buffer 的核心诉求是两个指针（read_idx / write_idx）管理区间，中间是有效数据，前面是已读废弃空间，后面是可写空间。这样 `MoveReadOffset` 是 O(1)，且天然支持 iovec 模式（可写区域直接传给 readv）。

**2. 数据搬迁 vs 扩容**

判断依据是剩余有效数据的大小：

- 搬迁（数据移动到头部）：代价 O(remaining_data)。适合常见场景——每次读入并消费少量数据，已读头部缓慢累积，数据量小所以搬迁轻量。
- 扩容（resize）：代价 O(buffer_size) 的内存分配和拷贝。适合突发大数据——读入几 MB body 还没处理完，尾部写不下十几个字节，搬几 MB 去腾几十字节不如直接扩容。

最优方案是设阈值：若 remaining_data < HeadIdleSize()，搬迁便宜；否则扩容。

**3. 零拷贝 Buffer 设计**

真正零拷贝的核心是不搬运数据。常见方案：

- 离散块链（如 Linux sk_buff、FreeBSD mbuf）：数据存储在固定大小的引用计数块中，丢弃数据只需调整块内偏移，拼接数据只需链表串联，全是指针操作。
- iovec 数组：维护不连续的 `{ptr, len}` 对，readv 直接读到这些区域，writev 直接发送，永不拼接。
- io_uring + 固定缓冲区（fixed buffers）：注册一块共享内存，通过 IORING_OP_READ_FIXED / WRITE_FIXED 让内核直接操作这块内存，从预分配区域分配/归还子区域。

代价是复杂度高——块管理、引用计数、内存碎片都需要精细化处理。

---

## 第3题：定时器实现

### 题目

高性能网络库中常见的定时器方案有小根堆、红黑树、时间轮。

1. 时间轮 vs timerfd + 小根堆，三个操作的复杂度对比？
2. 如果需要 100ms 精度超时检测，时间轮如何改造？
3. 取消定时器的竞态条件怎么处理？

### 答案

**1. 各操作对比**

| 操作 | 时间轮 | 小根堆 |
|------|--------|--------|
| 添加 | O(1)，直接定位槽位 | O(log n) |
| 刷新（延迟） | O(1)，重新入槽 | O(log n) 或 O(1) 惰性标记 |
| 到期触发 | O(1)，清空一个槽 | O(log n × k)，提取到期项 |
| 精度 | 固定粒度 | 灵活（取决于 timerfd 频率） |

时间轮的核心优势在连接密集场景的定时刷新（如 HTTP keep-alive 超时推迟）。每次通信都要刷新定时器，时间轮重新入槽 O(1)，而小根堆找到特定节点在堆中的位置需要 O(n) 的遍历查找。

**2. 毫秒级精度时间轮**

核心方案是**级联时间轮（cascading timer wheel）**，Linux 内核的经典实现：

- 第一级：10 槽 × 100ms 精度，覆盖 0~1s
- 第二级：60 槽 × 1s 精度，覆盖 1~60s
- 第三级：60 槽 × 60s 精度，覆盖 1~60min
- 第四级：24 槽 × 1h 精度，覆盖 1~24h

添加时按 delay 落在哪一级挂到对应槽。秒针走完一级的空槽就晋级，把下一级槽中的定时器重新分配到更细级别。所有操作摊销 O(1)。

**3. 取消定时器的竞态条件**

核心竞态：取消操作和到期执行并发。

最安全的方案是通过 RunInLoop 把所有定时器操作（添加、刷新、取消）投递到 EventLoop 线程串行执行，到期触发也在同一线程，天然不存在并发——这是该项目的做法。

weak_ptr 惰性清理：TimerWheel 内部维护 `unordered_map<id, weak_ptr>`。槽位 vector 中的 shared_ptr 释放后，weak_ptr 自动过期，清理 map 条目。这是事件驱动的惰性清理，不需要额外的析构通知。

---

## 第4题：HTTP 解析器与 pipeline

### 题目

项目支持 HTTP 长连接和请求管线化（pipeline）。

1. Content-Length 和 Chunked 如何标识消息边界？解析难度如何？
2. 收到不完整请求时，状态机如何恢复执行？为什么边收边解析？
3. pipeline 场景下，数据存哪里？耗时业务处理完如何继续处理后续请求？

### 答案

**1. Content-Length vs Chunked**

Content-Length：告诉接收方 body 精确长度，收到这么多字节就结束，后面是下一个消息。解析简单，但发送方必须预知 body 长度。

Chunked Transfer-Encoding：每个块前有十六进制长度 + CRLF，最后是 0 长度终止块。解析更复杂，因为：
- 长度是十六进制字符串，需要手动解码
- TCP 分片可能只读到块的前半部分
- 含 chunk extension 时需要跳过
- 末尾可能有 trailer header

解析 chunked 需要内层再套一个状态机：读长度 → 读数据 → 读尾部 CRLF → 循环，直到长度 0 的 chunk。

**2. 状态机从不完整数据的恢复**

状态机记录当前阶段（行/头/体），下次 epoll 可读事件触发时从断点继续：
- RECV_HTTP_LINE：请求行没读到完整 CRLF，等新数据
- RECV_HTTP_HEAD：头部没读到空行，等新数据
- RECV_HTTP_BODY：body 没收够，记录已收量 body.size()，下次从 Content-Length 减去已收量继续收

"边收边解析"的优势：
- 发现错误提前回复 4xx，不必等所有数据到齐
- 头部解析完毕即可路由，body 可流式转发
- 大 body 不会占用过多内存缓冲区

**3. pipeline 的处理流程**

当耗时业务提交到线程池时：
1. OnMessage 拷贝请求副本，调用 context->ReSet() 重置 HttpContext
2. 提交到线程池后立刻 return，停止当前消息循环
3. 此时 context 已恢复干净，pipeline 中的下一个请求数据留在 buffer 中
4. 线程池处理完毕，通过 RunInLoop 投递 OnAsyncComplete
5. OnAsyncComplete 调用 WriteReponse 发送响应后，调用 ProcessBufferedData() 触发下一轮 OnMessage
6. OnMessage 看到 buffer 中还有数据（第二个请求），继续解析处理

业务线程池处理 N 的同时，I/O 线程已经在读 N+1 了，但写回响应串行不会乱序。

---

## 第5题：异步回调与连接生命周期

### 题目

项目支持将耗时业务提交到独立线程池异步执行，执行完再投递回 I/O 线程发响应。

1. 业务线程处理时客户端已断连，如何安全避免崩溃？
2. shared_ptr/weak_ptr 能防 ABA 问题吗？递增 ID 又起什么作用？
3. 如果响应发错了连接，会导致什么安全问题？

### 答案

**1. 为什么需要 weak_ptr**

传裸指针：业务线程回写时连接可能已断（客户端超时、故障、服务器主动关闭），裸指针 use-after-free。

传 shared_ptr：连接永远无法释放。业务 lambda 持有 shared_ptr 延长了生命周期，客户端断开后 TcpServer::_conns 中的引用已被移除，但引用计数到不了 0。耗时业务会导致死连接积累，内存泄漏。

weak_ptr 的正确性：
- 业务线程持 weak_ptr，不延长连接生命周期
- 回调时 lock() 提升：连接活着，正常写响应；连接已死，丢弃 + 计数统计
- 连接真正释放由 TcpServer::_conns 中的 shared_ptr 控制，断开即清理

**2. ABA 问题防护**

std::shared_ptr 的控制块在引用计数归零时才释放，不会在控制块被复用时触发 ABA。标准 shared_ptr/weak_ptr 设计上已经防护了 ABA。

递增 ID 在这类代码中起另一个作用：用作定时器 ID，唯一标识一个连接的超时任务。因此即使 ABA 不是主要威胁，递增 ID 也是好的设计习惯。

需要注意的是：如果自己实现对象池（复用 Connection 内存而非每次都 new），就必须用递增 ID 或 generation counter 来防 ABA。那是另一种场景。

**3. 响应错发的安全后果**

把请求 N（来自连接 A）的响应发给连接 B，这是严重的安全漏洞：

- 数据泄露：A 的响应可能含 session token、订单记录等隐私，B 的客户直接看到
- 越权访问：如果响应含授权 cookie 或已认证重定向，B 的客户可能获取 A 的权限
- HTTP 语义破坏：响应乱序、状态码错配，客户端行为不可预测

OWASP 分类上属于 Sensitive Data Exposure，GDPR / PCI-DSS 合规场景下可能引发巨额罚款。

这也是 HTTP/2 引入流（stream）的原因——在连接内做多路复用隔离，每个流有独立 ID，从根本上杜绝此类问题。

---

## 第6题：EventLoop 与线程模型底层

### 题目

EventLoop 是整个网络库的事件引擎核心。

1. `wakeup()` 是如何实现的？为什么需要 wakeup？不用的话会有什么问题？
2. `RunInLoop()` 和 `queueInLoop()` 的区别是什么？什么场景下用哪个？
3. 如果在一个线程里创建了两个 EventLoop，会发生什么？如何检测这种错误？

### 答案

**1. wakeup() 的实现与必要性**

wakeup() 的核心实现是 **eventfd**。每个 EventLoop 在构造时创建一个 eventfd，注册到 epoll 中监听可读事件。调用 `wakeup()` 时向这个 fd 写入一个 8 字节整数（write），epoll 立即返回，EventLoop 从 epoll_wait 阻塞中唤醒。

为什么需要 wakeup：

- 当其他线程通过 `RunInLoop` 或 `queueInLoop` 向 EventLoop 投递回调时，EventLoop 可能正阻塞在 `epoll_wait` 上。没有 wakeup，新投递的回调要等到下一个网络事件到来才能被执行——延迟不可控（毫秒到秒级）。
- wakeup 保证了回调的**低延迟唤醒**，投递后 epoll_wait 立即返回，回调在本次循环中就被执行。

如果不使用 wakeup，典型问题场景：

- 空闲连接（无 I/O 事件）的定时器刷新无法及时执行
- 异步关闭连接的请求延迟，连接资源无法及时释放
- 跨线程投递的任务延迟导致逻辑错误（如业务线程回写响应卡在等待 I/O 事件到来）

**2. RunInLoop vs queueInLoop**

```cpp
// EventLoop.h
void runInLoop(Functor cb);     // 如果在当前线程，直接执行；否则 queue
void queueInLoop(Functor cb);   // 总是投递到队列
```

- **`RunInLoop`**：判断当前执行线程是否是 EventLoop 所属线程。如果是，直接同步调用回调；否则将回调追加到 pendingFunctors_ 队列，并调用 wakeup()。适用场景：调用者不确定当前是否在 EventLoop 线程，且希望避免不必要的跨线程投递开销（如连接建立时的初始化操作）。

- **`queueInLoop`**：无条件将回调追加到 pendingFunctors_ 队列，调用 wakeup()。适用场景：调用者确定自己在非 EventLoop 线程（如业务线程池），或者希望将回调推迟到本次循环的末尾执行（如更新 Channel 状态后统一处理）。

关键细节：`doPendingFunctors()` 在 epoll_wait 返回后执行，且通过 **swap 空队列** + 局部列表执行的技巧，减小临界区——加锁只发生在 swap 那一刻，回调执行时不在锁内，避免死锁。

**3. 每个线程只能有一个 EventLoop**

```cpp
// EventLoop 构造时：
if (t_loopInThisThread) {
    LOG_FATAL << "Another EventLoop exists in this thread";
} else {
    t_loopInThisThread = this;
}
```

通过 **thread_local 指针** `t_loopInThisThread` 检测。每个 EventLoop 构造时检查当前线程是否已有 EventLoop，有则直接 LOG_FATAL 终止。

这样设计的原因：one loop per thread 模型要求每个线程只处理一组 I/O 事件，多个 EventLoop 在同一线程会导致 epoll_wait 循环冲突——一个在阻塞，另一个无法得到 CPU，fd 的管理也混乱。

---

## 第7题：内存分配与对象池

### 题目

网络库涉及大量小对象（TcpConnection、Buffer、定时器节点）的频繁创建和销毁。

1. 频繁 `new`/`delete` 会导致什么问题？在高并发下影响有多大？
2. 如果让你设计 TcpConnection 的对象池，需要考虑哪些生命周期问题？和普通对象池有什么不同？
3. 项目中哪部分用到了 `std::make_shared` 而不是 `new`？为什么？有什么性能代价？

### 答案

**1. 高并发下频繁 `new`/`delete` 的问题**

- **性能开销大**：`malloc`/`free` 涉及用户态和内核态的锁竞争（arena 管理），在多线程高并发下锁竞争成为瓶颈。一次分配可能触发系统调用（brk/mmap），成本在微秒级。
- **内存碎片**：小对象反复分配释放导致堆外碎片，内存利用率下降。极端情况下 `malloc` 返回 ENOMEM 但实际空闲内存总量充足。
- **缓存不友好**：不同时期分配的对象在内存中分散，CPU cache miss 率上升。
- 实测数据：单线程 1000 万次 `new`/`delete` 耗时约 3-5 秒，同数量级 `shared_ptr` 管理开销上再加 1-2 倍。在万兆网卡的服务器上，内存分配会成为吞吐瓶颈。

**2. TcpConnection 对象池的难点**

TcpConnection 是**强异步对象**——它的析构和网络事件处理在不同执行流交叉，生命周期不由单一作用域决定。

普通对象池（如数据库连接池）的核心模式是"借-用-还"，使用者明确知道何时归还。TcpConnection 不同：

- 连接何时关闭由网络状态决定（对端 FIN、超时、应用层主动关闭），不是一个同步的"用完了"语义
- 复用 TcpConnection 意味着复用同一个 fd，但 fd 在多路复用中的注册状态、Channel 的挂载关系、EventLoop 的关联都需要重置
- **ABA 问题**：被复用的 TcpConnection 地址不变，但网络层可能持有旧的指向该地址的指针/weak_ptr，操作的是新连接但以为是旧连接——这正是递增 ID 或 generation counter 要解决的

合理做法：为 TcpConnection 添加一个 `uint64_t id` 字段，每次复用递增。所有回调、定时器都捕获 id + weak_ptr，使用前 double check。

**3. `make_shared` vs `new`**

项目中使用 `std::make_shared<TcpConnection>(...)` 而不是 `new TcpConnection(...)`。

原因：
- **异常安全**：`make_shared` 是原子操作，`new` + `shared_ptr` 构造之间如果插入其他表达式可能发生内存泄漏（C++17 后已修复，但习惯保留）
- **性能**：`make_shared` 一次分配控制块和对象（一个内存块），`new` 分两次分配，内存占用更小，cache 更友好
- **代码简洁**：没有裸指针出现

性能代价：`make_shared` 的对象在引用计数归零时，如果还有 `weak_ptr` 存活，控制块不能释放，对象内存也不能释放，推迟到最后一个 `weak_ptr` 销毁——对大对象影响较明显。但 TcpConnection 的生命周期语义下，连接断开后所有 `weak_ptr` 应该很快析构，问题不大。

---

## 第8题：SSL/TLS 集成

### 题目

HTTPS 需要在网络层加入 SSL/TLS 支持。

1. SSL_read/SSL_write 的语义和 read/write 有什么本质区别？为什么 SSL 错误处理更复杂？
2. 项目中 SSL 握手是在哪一步触发的？是同步还是异步？如果握手需要多次 I/O 怎么办？
3. 支持 SSL 后，Buffer 的设计需要做什么调整？加解密后的数据存在哪一层？

### 答案

**1. SSL_read/SSL_write vs read/write 的本质区别**

`read`/`write` 操作的是裸 TCP 字节流，内核只负责搬运，不关心内容。

`SSL_read`/`SSL_write` 操作的是加解密会话：
- `SSL_write(ssl, plaintext, n)` 在应用层将明文加密为密文，再通过底层的 `BIO`（内存缓冲区或 socket fd）发送
- `SSL_read(ssl, buf, n)` 从底层读取密文，解密后返回明文

**错误处理的复杂性**：
- `read` 出错返回 -1，检查 `errno == EAGAIN`/`EWOULDBLOCK` 即可
- `SSL_read`/`SSL_write` 返回 ≤ 0 时，必须调用 `SSL_get_error()` 区分：
  - `SSL_ERROR_WANT_READ`：底层读不完整，需要等待 epoll 可读事件后继续
  - `SSL_ERROR_WANT_WRITE`：底层写缓冲区满，需要等待 epoll 可写事件后继续
  - `SSL_ERROR_ZERO_RETURN`：连接已关闭
  - `SSL_ERROR_SYSCALL`：底层 I/O 错误
  - `SSL_ERROR_SSL`：SSL 协议错误

非阻塞 SSL 的关键难点就是：**不能假设一次 `SSL_read`/`SSL_write` 完成全部工作**，WANT_READ/WANT_WRITE 需要把控制权交还给 EventLoop，等待特定事件后重试。

**2. SSL 握手触发时机与异步重试**

SSL 握手在 `TcpConnection::connectEstablished()` 之后触发，即在 TCP 连接建立后立即开始。

握手指令是 `SSL_accept(ssl)`（服务器端）。由于是非阻塞 socket，握手可能需要多次往返：
1. `SSL_accept` 返回 ≤ 0，`SSL_get_error` 返回 `SSL_ERROR_WANT_READ`
2. 注册等待 epoll 可读事件
3. EventLoop 触发可读，再次调用 `SSL_accept`
4. 可能又需要 WANT_WRITE（发证书链）
5. 重复直到握手完成

实现方式通常借助 Channel 的事件监听：握手过程中动态调整 Channel 关注的 IO 事件（读/写），每次 epoll 触发就继续调用 `SSL_accept`。握手完成后才注册真正的读写回调。

**3. SSL 对 Buffer 设计的影响**

引入 SSL 后，Buffer 从"直接对应 socket 读写"变成了"对应 SSL 会话的明文读写"：

- **读路径**：socket fd 的读事件将加密数据送入 **底层 BIO 缓冲区**（通常是内存 BIO），然后调用 `SSL_read` 从 SSL 对象中读出解密后的明文存入应用的 **readable Buffer**
- **写路径**：应用将明文写入 **writable Buffer**，调用 `SSL_write` 加密后送入底层 BIO，然后从 BIO 取出密文通过 socket fd 发送
- 此时 Buffer 里存的是**明文**，加密/解密在 SSL 层完成

架构调整：
- 原来 `Channel::handleRead()` 直接 `::read(fd, buffer)` → 改为 `SSL_read(ssl_, buffer)`
- 原来 `Channel::handleWrite()` 直接 `::write(fd, buffer)` → 改为从 Buffer 中取数据 `SSL_write` 后，再从 BIO 取出密文 `::write(fd, ciphertext)`

---

## 第9题：sendfile 零拷贝与文件传输

### 题目

项目使用 sendfile 实现零拷贝文件传输。

1. sendfile 的零拷贝"零"在哪里？传统文件发送的数据拷贝路径是什么？sendfile 省掉了哪几步？
2. sendfile 对哪些场景无效？大文件传输和中小文件传输分别适合用什么方案？
3. 如果客户端支持 gzip，文件需要先压缩再发送，sendfile 还能用吗？怎么处理？

### 答案

**1. "零"在哪里？**

传统文件发送的四次拷贝路径：

```
磁盘 → [内核缓冲区] PageCache → [用户缓冲区] 应用 Buffer → [内核缓冲区] Socket Buffer → 网卡(NIC)
    DMA读取        CPU拷贝(read)         CPU拷贝(write)         DMA发送
```

共 4 次上下文切换（2 次系统调用 read + write），2 次 DMA 传输，2 次 CPU 拷贝。

**sendfile** 的路径：

```
磁盘 → [内核缓冲区] PageCache → [内核缓冲区] Socket Buffer → 网卡
    DMA读取        仅 DMA 描述符传递(无需CPU拷贝)       DMA发送
```

省掉了 2 次 CPU 拷贝（从内核到用户和从用户到内核），1 次系统调用（原来需要 read + write 两次，现在一次 sendfile）。

所以"零"是指 **CPU 零拷贝**——数据不经过 CPU 进行拷贝，全程 DMA 或仅描述符传递。页缓存到 Socket 缓冲区的传输在现代内核上通过 SG-DMA（Scatter-Gather DMA）直接完成。

**2. sendfile 的局限性与替代方案**

sendfile 无效的场景：

- **小文件**（< 几 KB）：系统调用开销占比过大，不如直接将文件缓存读入 Buffer 合并发送
- **需要加密/压缩的文件**：数据必须先到用户态处理，绕过不了 CPU
- **非文件描述符源**：如内存中的动态内容，sendfile 要求源必须是文件 fd
- **目标不是 socket**：sendfile 通常需要目标 fd 是 socket

方案选择：

| 场景 | 推荐方案 | 原因 |
|------|----------|------|
| 大文件（> 1MB） | sendfile 或 splice | 零拷贝优势明显，减少 CPU 占用 |
| 中小文件（< 1MB） | mmap + write | 可利用 page cache，多次访问命中率高 |
| 小文件（< 4KB） | 预读入 Buffer + write | 合并发送，减少系统调用次数 |
| 动态内容 | write Buffer | 数据本身在内存中，无需零拷贝 |
| SSL 加密 | 普通 write | 数据必须经过 SSL 层处理 |

**3. gzip + sendfile 的矛盾**

sendfile 发送的是原始文件内容，没法一边压缩一边零拷贝。因为 gzip 压缩需要在用户态完成。

解决方案：

- **预压缩**：部署时同时提供 `file.html` 和 `file.html.gz`，根据客户端 `Accept-Encoding` 决定返回哪个。此时 sendfile 发的是预压缩后的 `.gz` 文件，仍然可零拷贝。
- **首次命中压缩并缓存**：文件首次被请求时，压缩后存入磁盘缓存，后续请求直接 sendfile 发送缓存文件。
- **动态压缩**（不做零拷贝）：对于无法预知的内容，用 zlib 压缩后再 write 发送——这是数据内容与零拷贝的根本矛盾。

项目中的策略通常是三合一：预压缩静态资源，大文件用 sendfile，动态内容走 Buffer write。

---

## 第10题：优雅关闭与 TCP 半关闭

### 题目

TCP 连接的关闭比建连更复杂，需要考虑双方状态。

1. 解释 `shutdown(fd, SHUT_WR)` 和 `close(fd)` 的区别？HTTP 响应发送完应该用哪个？
2. 为什么需要关注 TCP 的 TIME_WAIT 状态？服务器端可能出现大量 TIME_WAIT 吗？怎么避免？
3. 项目的 TcpConnection 的关闭流程是什么样的？从用户调用 close 到 fd 真正关闭经过了哪些步骤？

### 答案

**1. `shutdown` vs `close`**

```cpp
close(fd);                // 释放 fd，引用计数归零才真正关闭
shutdown(fd, SHUT_WR);   // 关闭写端，发送 FIN，读端仍正常工作
```

核心区别：
- `close` 只是将 fd 引用计数减 1，计数到 0 时才关闭连接——如果 fd 被 fork 复制或被 `dup`，close 不会触发 FIN
- `shutdown(fd, SHUT_WR)` 不管引用计数，直接关闭写半部，发送 FIN。读半部仍在，可以接收对端的剩余数据

**HTTP 响应发完应该用哪个？**

HTTP 响应发送完后，理想做法是：

- **长连接 (Connection: keep-alive)**：什么都不关。等下一个请求。
- **短连接 (Connection: close)**：先调用 `shutdown(fd, SHUT_WR)` 发送 FIN，告诉客户端响应发完了。但**保留读半部**用于接收客户端可能的 TCP 重传或 FIN 确认。等到 socket 可读且 `read() == 0`（对端 FIN）时再 `close`。
- **也可以直接 `close()`**：但可能导致对端还在等数据时收到 RST（如果对端还有数据要发），或者 FIN 和之前的数据包乱序。

更细致的做法：`shutdown(fd, SHUT_WR)` 后，在 epoll 上继续等待可读事件，收完对端剩余数据和对端的 FIN，再调用 `close`。

**2. TIME_WAIT 与服务器**

TIME_WAIT 状态出现在先收到 FIN 的一侧发送最后一次 ACK 后。持续 **2MSL**（Linux 默认 60 秒）。作用是：
1. 确保被动关闭方重传 FIN 时能收到 ACK
2. 防止旧连接的数据包干扰新连接

**服务器端是否会有大量 TIME_WAIT**：

取决于谁先关闭连接：
- 服务器主动关闭（如 HTTP/1.0 短连接）→ 服务端产生 TIME_WAIT
- 客户端主动关闭（浏览器发送 FIN）→ 客户端产生 TIME_WAIT

在 HTTP/1.1 长连接模式下，服务器通常不主动关闭，TIME_WAIT 在客户端端。但如果有健康检查、连接超时主动关闭、或恶意短连接攻击，服务器上仍可能积累大量 TIME_WAIT。

**避免方法**：
- 使用 `SO_LINGER` 设置 `l_onoff=1, l_linger=0`：close 时发送 RST，不进入 TIME_WAIT。**但会丢失数据**，不推荐用于正常连接。
- 开启 `net.ipv4.tcp_tw_reuse`：允许在 TIME_WAIT 状态下的端口用于新连接（仅适用于客户端场景）。
- 开启 `net.ipv4.tcp_tw_recycle`：Linux 4.12 已移除，存在 NAT 场景问题。
- **根本方案**：设计成被动关闭方——让客户端主动断开连接。

**3. TcpConnection 的关闭流程**

```
用户调用 conn->shutdown()
        ↓
TcpConnection::shutdown()
  → 调用 loop_->runInLoop([this]() { shutdownInLoop(); })
        ↓
shutdownInLoop():
  → 检查是否已关闭 (state_ == kDisconnected)
  → 调用 shutdown(socket_->fd(), SHUT_WR)
  → state_ → kDisconnecting
        ↓
epoll 检测到可读，read() 返回 0 (对端 FIN)
        ↓
handleRead() 返回 0
  → 调用 closeCallback_
        ↓
TcpServer::removeConnection()
  → 从 _conns map 中删除 shared_ptr
  → 调用 conn->connectDestroyed()
        ↓
connectDestroyed():
  → Channel::remove()    // 从 epoll 移除 fd
  → socket_->close()      // close(fd)，引用计数已到 1，真正关闭
        ↓
TcpConnection 析构
  → 控制块中的 shared_ptr 计数归零
  → ~TcpConnection() 释放资源
```

关键设计点：
- 所有关闭操作都通过 `RunInLoop` 投递到 EventLoop 线程，**线程安全**
- 使用 `state_` 状态机防护重复关闭：`kConnected → kDisconnecting → kDisconnected`
- TcpServer 持有的是 `shared_ptr<TcpConnection>`，removeConnection 删除 map 中的条目才会触发真正析构
- Channel 在 fd 关闭前先从 epoll 移除，防止关闭后 fd 被复用导致 epoll 事件误触
