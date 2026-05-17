# 异步业务处理设计文档

## 概述

为 muduo 风格 HTTP 服务器增加异步业务处理能力：业务处理（路由 Handler）在独立的线程池中执行，不阻塞主 EventLoop 线程，同时保证超时断连场景下的安全性。

## 架构

```
┌─────────────────────────────────────────────────────────────┐
│                     EventLoop 线程                           │
│                                                             │
│  ┌─────────┐   ┌──────────────┐   ┌──────────────────────┐  │
│  │ 解析请求 │──▶│  查找路由     │──▶│  pool_id < 0 ?       │  │
│  │ (同步)   │   │ FindRouteEntry│   │  是: 同步执行 handler │  │
│  └─────────┘   └──────────────┘   │  否: 提交到线程池      │  │
│                                   └──────────┬───────────┘  │
│                                              │               │
│                                              ▼               │
│                                   ┌──────────────────────┐  │
│                                   │ OnAsyncComplete      │  │
│                                   │ (EventLoop 回调)      │  │
│                                   │  1. WriteReponse     │  │
│                                   │  2. ProcessBuffered  │  │
│                                   └──────────────────────┘  │
│                                              ▲               │
└──────────────────────────────────────────────┼───────────────┘
                                               │
              ┌────────────────────────────────┼────┐
              │ Worker 线程池                    │    │
              │                                │    │
              │  ┌──────────────────────────┐   │    │
              │  │ handler(req_copy, &rsp)  │───┘    │
              │  │ (业务处理)                │        │
              │  └──────────────────────────┘        │
              └─────────────────────────────────────┘
```

## 核心组件

### 1. ThreadPool

位置: `total_http.hpp`

轻量级线程池，功能：
- 固定数量的 Worker 线程
- 线程安全的任务提交 (`Submit`)
- 析构时等待所有任务完成并 Join 线程
- 使用 `std::mutex` + `std::condition_variable` 实现生产者-消费者队列

### 2. RouteEntry

```cpp
struct RouteEntry {
    std::regex pattern;
    Handler handler;
    int pool_id;  // -1 = EventLoop 同步执行, >=0 = ThreadPool ID
};
```

替代原有的 `std::pair<std::regex, Handler>`，在路由注册时指定 `pool_id`。

### 3. FindRouteEntry

替代原有的 `Route()` 和 `Dispatcher()`，职责分离：
- 查找路由匹配，返回 `handler` 函数对象和 `pool_id`
- **不执行 handler**
- 静态文件请求始终返回 `pool_id = -1`（同步）

### 4. OnAsyncComplete

Worker 线程中 handler 执行完毕后，在 EventLoop 线程中调用的回调：
1. `WriteReponse` — 组织并发送 HTTP 响应
2. 根据 `rsp.Close()` 决定调用 `Shutdown()` 或 `SetKeepaliveTimer()`
3. `ProcessBufferedData()` — 处理输入缓冲区中剩余的请求数据

## 数据流

### 同步路径 (pool_id < 0)

```
OnMessage → FindRouteEntry → handler(req, &rsp) → WriteReponse → context->ReSet()
```

与原有逻辑完全一致，无新增开销。

### 异步路径 (pool_id >= 0)

```
OnMessage → FindRouteEntry(handler, pool_id)
          → HttpRequest req_copy = req (拷贝请求)
          → context->ReSet() (重置上下文)
          → weak_conn = weak_ptr(conn)
          → loop = conn->GetLoop()
          → thread_pool[pool_id]->Submit([handler, weak_conn, loop, req_copy, rsp] {
                // Worker 线程
                handler(req_copy, &rsp);
                // 投递回 EventLoop
                loop->RunInLoop(bind(&HttpServer::OnAsyncComplete, this,
                                    weak_conn, req_copy, rsp));
            })
          → return (OnMessage 返回)
```

## 超时断连安全性

### 问题

如果业务处理时间过长（如大文件 I/O），在 Worker 线程执行期间客户端可能超时断开连接。此时：
1. 连接被释放，处于 `DISCONNECTED` 状态
2. socket 被关闭
3. Connection 可能被销毁

### 解决方案：weak_ptr 模式

```cpp
void OnAsyncComplete(const std::weak_ptr<Connection> &weak_conn, ...) {
    auto conn = weak_conn.lock();
    if (!conn) {
        _async_discarded++;  // 连接已释放，丢弃响应
        return;
    }
    // conn 仍然存活，发送响应
    WriteReponse(conn, req, rsp);
    ...
}
```

- EventLoop 一侧持有 `shared_ptr<Connection>`（在 `TcpServer::_conns` 映射表中）
- Worker 线程只持有 `weak_ptr<Connection>`
- 如果客户端断开，`ReleaseInLoop` 将 Connection 从 `_conns` 移除，`shared_ptr` 计数归零触发析构
- 此时 `weak_ptr::lock()` 返回 `nullptr`，异步回调安全跳过
- `_async_discarded` 原子计数器记录被丢弃的响应数

## 缓冲区残留数据处理

### 问题

OnMessage 的 `while` 循环中处理完一个请求后，缓冲区可能还有下一个请求的数据（HTTP Pipelining）。对于异步路径，OnMessage 直接返回，剩余数据留在缓冲区。

### 解决方案：ProcessBufferedData

在 `OnAsyncComplete` 中，发送完响应后调用 `conn->ProcessBufferedData()`：

```cpp
void Connection::ProcessBufferedData() {
    if (_in_buffer.ReadAbleSize() > 0 && _message_callback) {
        _message_callback(shared_from_this(), &_in_buffer);
    }
}
```

这会在 EventLoop 线程中重新触发 `OnMessage` 处理剩余数据。

## 线程安全分析

### 写后读 — 无竞态

```
EventLoop线程:                Worker线程:
1. req_copy = req（拷贝）
2. handler(req_copy, &rsp) ── 3. handler() 修改 rsp
                               4. loop->RunInLoop(...)
5. OnAsyncComplete 读取 rsp
```

由于步骤 4 的 `RunInLoop` 在 Worker 线程调用，它**不会立即执行**回调，而是将任务排入 EventLoop 的任务队列并唤醒 epoll。步骤 5 在 EventLoop 的下一次事件循环迭代中执行，此时 Worker 线程已经完成对 `rsp` 的修改。这是一个天然的 "happens-before" 关系。

### 共享数据访问矩阵

| 数据 | 访问位置 | 线程安全机制 |
|------|---------|------------|
| 路由表 `_get_route` 等 | EventLoop（启动时写入），Worker（运行时只读） | 写完成后无并发读 |
| `_thread_pools` | EventLoop（提交任务、查找线程池） | 启动后只读 |
| `_async_discarded` | EventLoop + Worker | `std::atomic<size_t>` |
| `HttpRequest req_copy` | Worker | 每个 Worker 任务持有独立拷贝 |
| `HttpResponse rsp` | Worker → EventLoop | Worker 写完后 EventLoop 才读 |
| `Connection` | EventLoop | `weak_ptr` 保护 |
| `conn->_in_buffer` | EventLoop | 只被 EventLoop 线程访问 |
| `conn->_out_buffer` | EventLoop | 只被 EventLoop 线程访问 |

### 路由表线程安全

路由通过以下方式注册：
```cpp
server.Get("/hello", Hello, 1);   // setupRoutes 阶段
server.Listen();                   // 开始接受连接
```

`Listen()` 调用 `_server.Start()` 后才开始处理请求。在此之前所有路由都已注册完毕。因此路由表在运行期间是只读的，多个 Worker 线程并发读取没有竞态。

### 无锁设计的依据

异步路径中 Handler 接收的是 `HttpRequest` 的**拷贝**（`req_copy`），对原 `HttpRequest` 无影响。Worker 线程与 EventLoop 线程之间通过 "任务队列" 交换数据，无共享可变数据。因此不需要额外加锁。

## API 变更

### HttpServer 新增方法

```cpp
// 创建线程池
void CreateThreadPool(int pool_id, int num_threads);

// 路由注册（新增 pool_id 参数）
void Get(const std::string &pattern, const Handler &handler, int pool_id = -1);
void Post(const std::string &pattern, const Handler &handler, int pool_id = -1);
void Put(const std::string &pattern, const Handler &handler, int pool_id = -1);
void Delete(const std::string &pattern, const Handler &handler, int pool_id = -1);

// 优雅关闭（先停止线程池，再停止 EventLoop）
void Stop();
```

### Connection 新增方法

```cpp
EventLoop *GetLoop() const;               // 获取关联的 EventLoop
void ProcessBufferedData();               // 处理缓冲区残留数据
```

### pool_id 语义
| pool_id | 行为 | 执行线程 |
|---------|------|---------|
| `-1` (默认) | 同步执行 | EventLoop 线程 |
| `>= 0` | 异步执行 | 对应 ID 的 ThreadPool |

### 使用示例

```cpp
void SetupRoutes(HttpServer &server) {
    // 创建线程池
    server.CreateThreadPool(1, 4);   // 常规业务：4 线程
    server.CreateThreadPool(2, 2);   // 文件操作：2 线程

    // 业务按类型分组到不同线程池
    server.Get("/hello", Hello, 1);     // 异步
    server.Post("/login", Login, 1);    // 异步
    server.Put("/1234.txt", PutFile, 2); // 异步
    server.Delete("/1234.txt", DelFile, 2); // 异步
}
```

## 安全修复：零碎报文攻击防护

### 漏洞描述

恶意客户端可以发送极少量数据（几个字节），触发 epoll 事件，但不完成一个完整的 HTTP 请求。由于 `Connection::HandleEvent()`（`total_server.hpp:1004`）在每个 epoll 事件上都会调用 `_loop->TimerRefresh(_conn_id)` 刷新**非活跃超时定时器**，导致连接可以被无限延长，占用服务器资源。

### 根因分析

1. `TcpServer::NewConnection()`（`total_server.hpp:1354`）启动非活跃超时定时器（`_conn_id`）
2. 该定时器在每次 epoll 事件时被 `HandleEvent` 刷新
3. 保活定时器（`_keepalive_timer_id`）仅在完整 HTTP 请求被处理后（`WriteReponse` 中）才启动
4. 零碎报文触发的 `OnMessage` 无法完成解析，`RecvStatu != RECV_HTTP_OVER` 导致在 `OnMessage` 早期返回
5. `CancelKeepaliveTimer()`（`total_http.hpp:1318-1322`）永远不会被这些零碎报文到达

要利用此漏洞，客户端只需在每个定时器到期前发送少量字节即可无限维持连接。

### 修复方案（方案一）

在连接建立时立即启动保活定时器，使连接受双重定时器保护：

```cpp
// total_http.hpp - HttpServer::OnConnected()
if (_keepalive_timeout > 0) {
    conn->SetKeepAliveTimeout(_keepalive_timeout);
    conn->SetKeepaliveTimer();  // 连接建立即启动保活定时器，防止恶意客户端零碎报文绕过
}
```

### 安全性分析

| 定时器 | 刷新条件 | 被零碎报文绕过？ |
|--------|---------|----------------|
| 非活跃超时（`_conn_id`） | 每次 epoll 事件（`HandleEvent`） | **可绕过** |
| 保活定时器（`_keepalive_timer_id`） | 仅在完整请求处理后（`WriteReponse` / `OnAsyncComplete`） | **不可绕过** |

保活定时器的 `SetKeepaliveTimerInLoop` 在设置时会对旧定时器调用 `Release`，因此调用是安全的——旧定时器超时时连接可能尚未建立完成，但 `_statu` 检查会阻止释放。双重定时器确保即使零碎报文不断刷新非活跃超时，保活定时器也不会被刷新。

### 实现详情

修改位置：`total_http.hpp:1288`
```cpp
conn->SetKeepaliveTimer();
```

此方法线程安全，因为 `OnConnected` 在 EventLoop 线程中执行（由 `EstablishedInLoop` 调用），可以直接调用。

### 安全性验证

连接关闭路径均受 `_statu != CONNECTED` 保护：

- **正常关闭**：`ShutdownInLoop()` → `_statu = DISCONNECTING` → 保活定时器超时检查 `_statu` 后安全跳过
- **客户端断连**：`ReleaseInLoop()` → 取消保活定时器 → `_statu = DISCONNECTED`
- **短连接场景**：`WriteReponse` 中调用 `Shutdown()` → `ShutdownInLoop` 设置 `DISCONNECTING` → 保活定时器若后续超时安全跳过

## 注意事项

1. **Handler 线程安全性**：异步执行的 Handler 在 Worker 线程中运行，必须可重入。如果 Handler 访问共享数据（如全局变量、数据库连接），需自行保护。
2. **响应顺序**：异步路径下，HTTP 响应顺序不一定与请求顺序一致。HTTP/1.1 不支持乱序响应，如果客户端发送了多个请求（pipelining），同步/异步混合可能导致响应顺序错乱。建议保持同一连接上的业务类型一致。
3. **线程池数量**：根据业务类型分组，避免过多的线程导致上下文切换开销。
4. **内存**：异步路径中每个任务拷贝 `HttpRequest` 和 `HttpResponse`，对于大请求体可能有额外内存开销。
