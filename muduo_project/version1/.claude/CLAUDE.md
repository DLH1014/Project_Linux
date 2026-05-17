# 项目上下文 — HTTP/HTTPS 服务器组件

## 项目概况

高性能 Reactor 架构 HTTP/HTTPS 服务器组件，基于 Muduo 网络库思路自实现，用于 C++ 开发工程师面试准备。

## 架构设计

### Reactor 模型
- **Main-Sub Reactor 架构**：主 Reactor（main Reactor）负责 accept 新连接，多 Sub Reactor（sub Reactor）负责已建立连接的 IO 事件处理
- **SO_REUSEPORT**：内核级 listen socket 分片，每个工作线程独立 listenfd，内核将新连接分配到对应线程的 accept 队列，消除 `listen_lock` 竞争，提高缓存亲和性
- vs 单 Reactor 模式：单 Reactor 在 accept 和 IO 处理间切换时有明显的竞争开销；SO_REUSEPORT 下线程隔离更彻底

### 核心组件
- **Reactor**（事件循环）: epoll + eventfd 驱动，负责事件分发
- **SSL/TLS 非阻塞握手**: 基于 OpenSSL 状态机，用户代码通过 epoll 驱动 `SSL_do_handshake` 循环调度
  - 自己的代码控制：何时唤醒握手事件、读数据、写数据、分析数据
  - OpenSSL 内部状态机控制：握手协议本身的推进（证书验证、密钥协商等），通过 `SSL_get_error()` 返回 `SSL_ERROR_WANT_READ/WANT_WRITE` 告诉调用者需要注册什么事件
- **TCP 粘包拆包**: Length-Value 帧（4 字节包头 + 负载），环形缓冲区（O(1) 入队/出队，避免线性缓冲区的 O(n) memmove），动态扩容（按需加倍分配）
- **定时器**: 时间轮（O(1) 插入/删除）适用于大量连接、超时时间相近的场景
- **优雅关闭**: SIGINT → 停止 accept → 等待正在处理的请求 → 超时（10s）→ 强制关闭，四次挥手序列

### 连接管理
- **连接状态机**: 10+ 状态（CONNECTED → TLS_HANDSHAKING → TLS_ESTABLISHED → WORKING → HALF_CLOSE → ... → DISCONNECTED）
- **fd 复用竞态**: 内核 `__alloc_fd` 策略（最小可用整数分配），正确销毁顺序：先移除 epoll → close → 释放连接对象。不正确的顺序会导致新连接误用旧事件
- **跨线程通信**: eventfd + 任务队列（生产者-消费者模型），线程本地数据与共享数据分区，"One Thread Per Connection" 原则

### 协议分层
网络传输（Reactor/epoll）→ 协议解析（HttpParser）→ 业务回调（Router），每层通过回调机制解耦

### SSL 非阻塞握手循环流程
```
非阻塞 connect 返回 → Channel 注册 EPOLLOUT
  → epoll 触发 EPOLLOUT → SSL_do_handshake()
    → SSL_ERROR_WANT_READ → 修改 Channel 注册 EPOLLIN
    → SSL_ERROR_WANT_WRITE → 修改 Channel 注册 EPOLLOUT  
    → SSL_ERROR_NONE → 握手完成，进入 WORKING 状态
```

## 面试核心知识点

### 基础问题
1. **为什么选择 Reactor 模式**：事件驱动 + 非阻塞 IO，单线程处理数千连接（对比：BIO 每连接一线程 → 上下文切换开销大；select/poll 有 O(n) 扫描限制）
2. **Reactor 几种模式的对比与应用场景**：单 Reactor（简单低负载）、Main-Sub Reactor（通用高性能）、Reactor Per Thread（极致隔离但连接数受限）
3. **SO_REUSEPORT 与自定义分发对比**：SO_REUSEPORT 由内核分配合适性更好（缓存亲和、内核自动均衡），自定义分发（单点 accept +分发给工作线程）会引入跨线程通信开销

### 深入追问
4. **SSl_do_handshake 的所有权**：epoll 驱动循环由用户代码实现调度，OpenSSL 状态机控制握手协议推进。用户代码负责事件注册和回调触发，不亲自实现握手协议的报文解析
5. **TCP 粘包处理策略 vs HTTP 的 Content-Length**：为什么需要应用层帧协议，以及 HTTP 的 Content-Length/Transfer-Encoding: chunked 本身就是应用层帧
6. **时间轮为什么 O(1)**：哈希槽 + 指针转动，插入直接挂到当前槽，删除直接摘除
7. **fd 复用竞态**：旧连接关闭后 fd 被新连接重用，错误的事件处理顺序会误伤新连接。解决方案：先 epoll_ctl(EPOLL_CTL_DEL) 再 close 再释放资源
8. **单 Reactor 的瓶颈**：accept 期间无法处理 IO → IO 期间无法 accept → 大量短连接场景下吞吐量骤降

## 相关知识链接

- 飞书 CLI 可用：`lark-cli` 已在 PATH，通过 `lark-cli docs +create --title "标题" --markdown @./file.md` 创建文档
- 全局 Skill 文件位置：`/home/summer/.claude/custom-skills/`
- Memory 文件位置：`/home/summer/.claude/projects/-home-summer----demo-muduo-project-version1/memory/`
