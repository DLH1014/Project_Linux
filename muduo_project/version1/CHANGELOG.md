# 修改记录

## 功能一：集中配置系统

### 新增文件

#### config.hpp
`ServerConfig` 类，提供 key=value 格式的配置文件解析能力。

**接口：**
- `Load(filename)` — 从文件加载配置
- `GetInt(key, default)` — 获取整型配置值
- `GetString(key, default)` — 获取字符串配置值
- `GetBool(key, default)` — 获取布尔配置值
- `SetInt(key, val)` / `SetString(key, val)` — 设置配置值

**支持的配置项：**

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| port | 8085 | HTTP 端口 |
| https_port | 8443 | HTTPS 端口 |
| thread_count | 3 | 工作线程数 |
| timeout | 10 | 非活跃连接超时秒数 |
| basedir | ./wwwroot/ | 静态资源根目录 |
| ssl_cert | cert.pem | SSL 证书路径 |
| ssl_key | key.pem | SSL 私钥路径 |
| max_connections | 10000 | 最大连接数限制 |

#### server.conf
示例配置文件，位于项目根目录。

---

### 修改文件

#### total_http.hpp
- 新增 `#include "config.hpp"`
- 新增 `HttpServer(const ServerConfig& config)` 构造函数，从配置对象中读取所有参数（port, timeout, thread_count, max_connections, basedir）

---

## 功能二：优雅关闭 (Graceful Shutdown)

### 修改文件

#### total_server.hpp

**EventLoop 类：**
- 新增私有成员 `std::atomic<bool> _stop`
- 构造函数初始化 `_stop(false)`
- 新增 `Stop()` 方法：设置 `_stop = true` 并写入 eventfd 唤醒 epoll_wait
- `Start()` 方法：循环条件从 `while(1)` 改为 `while(!_stop)`

**LoopThreadPool 类：**
- 新增 `StopAll()` 方法：遍历所有子 EventLoop 调用 `Stop()`

**TcpServer 类：**
- 新增 `GetBaseLoop()` 方法：返回基 EventLoop 指针（用于信号处理注册）
- 新增 `Stop()` 方法：依次调用 `_baseloop.Stop()` 和 `_pool.StopAll()`

**新增头文件：**
- `#include <sys/signalfd.h>` — 用于将信号转换为文件描述符事件

#### main.cc
- 使用 `sigprocmask` 阻塞 SIGINT/SIGTERM
- 创建 `signalfd` 接收阻塞的信号
- 在 baseloop 上注册 `Channel` 监控 signalfd
- 收到信号时调用 `baseloop->Stop()` 触发关闭序列
- 服务器退出后清理 signalfd 资源

---

## 功能三：连接数限制

### 修改文件

#### total_server.hpp

**TcpServer 类：**
- 新增私有成员 `size_t _max_connections`，默认值 0（0 表示不限制）
- 新增 `SetMaxConnections(size_t max)` 方法
- 构造函数初始化列表添加 `_max_connections(0)`
- `NewConnection()` 方法增加检查：
  ```cpp
  if (_max_connections > 0 && _conns.size() >= _max_connections) {
      DBG_LOG("MAX CONNECTIONS REACHED, REJECT CONNECTION: %d", fd);
      close(fd);
      return;
  }
  ```

---

## 额外修复

### ssl_wrapper.hpp
- `SslContext` 单例模式重构：移除 `static SslContext* instance` 和 `static std::mutex mtx` 成员
- 改为 C++11 线程安全的 Meyer's Singleton：`static SslContext inst;`
- 修复 `SslContext::Instance().Get()` → `SslContext::Instance()->Get()`

### total_server.hpp (Connection::EstablishedInLoop)
- `SslContext::Instance().Get()` → `SslContext::Instance()->Get()`（编译错误修复）

### Makefile
- `https_server` 和 `http_server` 依赖中添加 `config.hpp`

---

## 验证记录

```
编译:   make https_server     ✓ 通过（仅有原有警告）
启动:   ./https_server        ✓ 正常
配置:   LOAD CONFIG: server.conf  ✓
请求:   GET /hello HTTP/1.1 ...   ✓ 正常响应
关闭:   RECEIVE SIGNAL 2, SHUTTING DOWN... → SERVER SHUTDOWN COMPLETE  ✓
```

---

## 功能四：请求体大小限制 (Request Body Size Limit)

### 修改文件

#### total_http.hpp

**HttpContext 类：**
- 新增私有成员 `uint64_t _max_body_size`，默认值 0（0 表示不限制）
- 新增 `SetMaxBodySize(uint64_t size)` 方法
- `RecvHttpBody()` 方法增加检查：Content-Length 超过限制立即返回 413；分块接收时累积大小超过限制也返回 413

**HttpServer 类：**
- 新增私有成员 `uint64_t _max_body_size`
- `OnConnected()` 中将 `_max_body_size` 传递给 `HttpContext`
- `HttpServer(const ServerConfig&)` 构造函数中从配置读取 `max_body_size`

---

## 功能五：Gzip 压缩传输

### 新增文件

#### compressor.hpp
`GzipCompressor` 类，封装 zlib 的 gzip 格式压缩功能。

**接口：**
- `Compress(input, output)` — 使用 zlib 的 deflate 进行 gzip 压缩（windowBits = 15+16）
- `IsCompressible(content_type)` — 判断 Content-Type 是否适合压缩（text/*, application/json 等）

### 修改文件

#### total_http.hpp

**HttpServer 类：**
- 新增私有成员 `bool _enable_gzip`（默认 false）和 `size_t _gzip_threshold`（最小压缩大小，默认 1KB）
- 新增 `EnableGzip(bool)` 和 `SetGzipThreshold(size_t)` 方法
- `WriteReponse()` 中检测 `Accept-Encoding: gzip`，对符合条件的 body 进行 gzip 压缩，设置 `Content-Encoding: gzip`
- `HttpServer(const ServerConfig&)` 构造函数中从配置读取 `enable_gzip`

#### Makefile
- 添加 `-lz` 链接参数

---

## 功能六：Sendfile 零拷贝发送

### 修改文件

#### total_server.hpp

**Socket 类：**
- 新增 `#include <sys/sendfile.h>`
- 新增 `SendFile(int filefd, off_t *offset, size_t count)` 方法，封装 `sendfile()` 系统调用

**Connection 类：**
- 新增结构体 `SendFileInfo`（filefd, offset, remain）
- 新增成员 `std::unique_ptr<SendFileInfo> _sendfile_info`
- 新增 `SendFileInLoop(headers, filefd, offset, count)` 方法：将 HTTP 头写入输出缓冲区，设置待发送文件信息
- 新增 `SendFile(headers, filefd, offset, count)` 公有方法（线程安全，通过 RunInLoop 转发）
- `HandleWrite()` 重写：优先发送输出缓冲区中的 HTTP 头，再使用 sendfile 发送文件体，EAGAIN 时等待下次 EPOLLOUT
- `ReleaseInLoop()` 增加清理：关闭 sendfile 文件描述符

#### total_http.hpp

**HttpResponse 类：**
- 新增成员 `bool _use_sendfile` / `std::string _sendfile_path` / `uint64_t _sendfile_offset` / `uint64_t _sendfile_size`
- `ReSet()` 中新增对应字段的清理

**HttpServer 类：**
- 新增私有成员 `bool _enable_sendfile`（默认 false）
- 新增 `EnableSendfile(bool)` 方法
- `FileHandler()` 重写：当 sendfile 启用且不需要 gzip 压缩时，设置 sendfile 字段替代读取文件；增加 Range 请求处理逻辑
- `WriteReponse()` 重写：检测 `_use_sendfile`，构建响应头后调用 `conn->SendFile()` 零拷贝发送
- `HttpServer(const ServerConfig&)` 构造函数中从配置读取 `enable_sendfile`

---

## 功能七：Range 请求 / 分片下载 (206 Partial Content)

### 修改文件

#### total_http.hpp

**HttpRequest 类：**
- 新增成员 `std::vector<std::pair<uint64_t, uint64_t>> _ranges`
- `ReSet()` 中新增 `_ranges.clear()`
- 新增 `HasRange()` / `GetRanges()` 方法
- 新增 `ParseRangeHeader(file_size)` 方法：解析 `Range: bytes=start-end` 格式，支持单范围、后缀范围（`-500`）、开范围（`9500-`），不支持多范围返回 false

**Util 类：**
- 新增 `FileSize(filename)` 静态方法，通过 `stat()` 获取文件大小

**HttpServer 类：**
- `FileHandler()` 增加 Range 请求处理：
  - 解析 Range 头，计算实际范围
  - 有效范围：设置 `_statu = 206`，设置 `Content-Range: bytes start-end/total`
  - 无效范围：设置 `_statu = 416`
  - sendfile 模式：调整偏移和大小
  - 普通模式：读取范围部分

---

## 配置文件扩展（server.conf）

新增配置项：
```
# Gzip 压缩 (on/off)
enable_gzip = true

# 请求体最大大小 (字节)
max_body_size = 10485760

# Sendfile 零拷贝 (on/off)
enable_sendfile = true
```

---

## 验证记录

```
编译:   make https_server     ✓ 通过（仅有原有警告）
启动:   ./https_server        ✓ 正常
GET /   curl http://localhost:8085/    ✓ 200 OK，index.html 内容正确
Gzip:   curl --compressed http://localhost:8085/large.txt   ✓ Content-Encoding: gzip
Range:  curl -H "Range: bytes=0-9" http://localhost:8085/index.html   ✓ 206 Partial Content
416:    curl -H "Range: bytes=99999-999999" http://localhost:8085/index.html   ✓ 416 Range Not Satisfiable
413:    POST 大请求体 http://localhost:8085/login   ✓ 413 Payload Too Large
```

---

---
## 功能八：保活机制 (Keep-Alive)

### 前置修复

#### total_server.hpp (TimerWheel)

**RemoveTimer 安全性修复：**
- 修改 `RemoveTimer()`：仅在 weak_ptr 已过期时擦除 `_timers` 条目，避免旧 TimerTask 析构时误删新条目

**TimerRefreshInLoop 防御性检查：**
- 新增 `if (!pt) return;` 检查，防止 `weak_ptr::lock()` 返回空时的空指针解引用

---

### 新增功能

#### total_server.hpp

**Socket 类：**
- 新增 `SetKeepAlive(idle, interval, count)` 方法，配置 TCP keepalive（SO_KEEPALIVE + TCP_KEEPIDLE/TCP_KEEPINTVL/TCP_KEEPCNT）

**Connection 类：**
- 新增私有成员 `uint32_t _keepalive_timeout`（保活超时秒数）
- 新增私有成员 `uint64_t _keepalive_timer_id`（独立保活定时器 ID，`_conn_id | 1ULL<<63`）
- 新增 `SetKeepaliveTimerInLoop()` / `CancelKeepaliveTimerInLoop()` 私有方法
- 新增 `SetKeepAliveTimeout(sec)` / `SetKeepaliveTimer()` / `CancelKeepaliveTimer()` / `SetTcpKeepAlive()` 公有方法
- `EstablishedInLoop()` 中初始化 `_keepalive_timer_id`
- `ReleaseInLoop()` 中清理保活定时器

**TcpServer 类：**
- 新增 `_tcp_keepalive` / `_tcp_keepidle` / `_tcp_keepintvl` / `_tcp_keepcnt` 成员
- 新增 `EnableTcpKeepAlive(idle, interval, count)` 方法
- `NewConnection()` 中传递 TCP keepalive 设置

#### total_http.hpp

**HttpServer 类：**
- 新增私有成员 `uint32_t _keepalive_timeout`，默认 5 秒
- `OnConnected()` 中传递 `_keepalive_timeout` 给 Connection
- `WriteReponse()` 中为 keep-alive 响应添加 `Keep-Alive: timeout=N` 头
- `OnMessage()` 中管理保活定时器：请求到达时取消，keep-alive 响应发送后启动

#### server.conf

新增配置项：
```
keepalive_timeout = 5
tcp_keepalive = true
tcp_keepidle = 60
tcp_keepintvl = 10
tcp_keepcnt = 3
```

---

### 设计要点

- **双定时器 ID**：非活跃定时器（`_conn_id`）和保活定时器（`_conn_id | 0x8...`）使用不同 ID，互不干扰
- **三层面保活**：传输层（TCP keepalive）+ HTTP 协议层（Keep-Alive 头）+ 应用层（保活定时器）
- **管道支持**：HandleEvent 不做修改，仍通过 TimerRefresh 刷新非活跃定时器

### 验证记录

```
编译:   make https_server     ✓ 通过（仅有原有警告）
Keep-Alive 头: curl -H "Connection: keep-alive" http://localhost:8085/hello   ✓ Keep-Alive: timeout=5
连接复用: curl --next -H "Connection: keep-alive" URL ...   ✓ Re-using existing connection
短连接: curl http://localhost:8085/hello   ✓ Connection: close，无 Keep-Alive 头
```

---

## 功能九：多级超时 + 主动探测保活 (Active Probe)

### 修改文件

#### total_server.hpp

**新增 `ProbeStatu` 枚举：**
```cpp
enum ProbeStatu {
    PROBE_IDLE = 0,
    PROBE_WAITING_PONG = 1,
    PROBE_RELEASE = 2
};
```

**Connection 类新增成员：**
- `ProbeStatu _probe_statu` — 探测状态
- `int _probe_count` / `int _max_probes` — 当前探测次数 / 最大探测次数
- `uint32_t _probe_interval` — 探测间隔（秒）
- `uint64_t _probe_timer_id` — 探测定时器 ID（`_conn_id | 1ULL<<62`）
- `ProbeCallback _probe_callback` — 探测回调（发送 `\r\n`）

**Connection 类新增方法：**
- `SetActiveProbeInLoop(cb, interval, max_probes)` — 设置探测参数
- `OnKeepaliveTimeoutInLoop()` — 保活超时后进入 PROBING 状态
- `StartProbingInLoop()` — 创建探测定时器
- `SendProbeInLoop()` — 发送探测包，检查最大失败次数
- `OnProbeTimeoutInLoop()` — 探测超时处理，重试或释放
- `ResetProbeStateInLoop()` — 收到 Pong 后重置为 PROBE_IDLE
- `SetActiveProbe(cb, interval, max_probes)` — 公有线程安全包装

**Connection 类修改：**
- `SetKeepaliveTimerInLoop()`：回调从 `Release` 改为 `OnKeepaliveTimeoutInLoop`，使用 `shared_from_this()` 替代 raw `this`
- `CancelKeepaliveTimerInLoop()`：追加 `ResetProbeStateInLoop()`
- `HandleRead()`：在 `_message_callback` 前插入 Pong 检测（`PROBE_WAITING_PONG` 时先重置状态）
- `ReleaseInLoop()`：增加探测定时器清理

**修复：**
- `TimerWheel`：成员 `_timers` 调整到 `_wheel` 之前声明，修复 C++ 析构顺序导致的 use-after-free
- `Socket::CreateServer`：`ReuseAddress()` 移到 `Bind()` 之前调用
- `LoopThread`：新增 `~LoopThread()` 析构时 `detach()` 线程
- `LoopThreadPool`：新增 `~LoopThreadPool()` 释放 `LoopThread*` 对象

#### total_http.hpp

**HttpServer 类新增：**
- 私有成员 `bool _enable_active_probe`（默认 false）、`uint32_t _probe_interval`（默认 2）、`uint32_t _max_probes`（默认 3）
- 公有方法 `EnableActiveProbe(enable, interval, max_probes)` — 启用/配置主动探测
- 公有方法 `SetKeepAliveTimeout(sec)` — 设置保活超时
- 公有方法 `Stop()` — 停止服务器（封装 `_server.Stop()`）

**HttpServer 类修改：**
- `OnConnected()`：当 `_enable_active_probe` 时调用 `conn->SetActiveProbe()` 注册发送 `\r\n` 的回调
- 默认构造函数：初始化探测成员为默认值
- 配置构造函数：从 `server.conf` 读取 `enable_active_probe`、`probe_interval`、`max_probes`

#### server.conf

新增配置项：
```
enable_active_probe = false
probe_interval = 2
max_probes = 3
```

#### Makefile

新增目标：
```
TEST_LIBS = -lgtest -lgtest_main -lpthread
test_probe: test_probe.cc total_http.hpp total_server.hpp ssl_wrapper.hpp config.hpp compressor.hpp
    $(CXX) $(CXXFLAGS) -DNO_SSL -o test_probe test_probe.cc $(TEST_LIBS) $(COMPRESS_LIBS) $(LDFLAGS)
test: test_probe
    ./test_probe
```

### 新增文件

#### test_probe.cc

基于 gtest 框架的 11 个测试用例，覆盖 5 个测试套件：

| 测试套件 | 测试用例 | 说明 |
|---------|---------|------|
| `BufferTest` | WriteAndRead / WriteLargeData | Buffer 读写功能验证 |
| `ProbeStatuTest` | EnumValues | 探测状态枚举值校验 |
| `HttpParseTest` | GetRequestWithKeepalive / PostRequestWithClose / BadRequest | HTTP 请求解析 |
| `ProbeIntegrationTest` | BasicRequest / ProbingKeepsConnectionAlive / ProbingTimeoutReleasesConnection / MultipleRequestsKeepAlive | 启动 HTTP 服务器，socket 客户端验证完整探测流程 |
| `KeepaliveFallbackTest` | KeepaliveTimeoutReleasesConnection | 未启用探测时原保活行为不变 |

### 设计要点

- **三级超时**：非活跃超时（`_conn_id`）→ 保活超时（`_conn_id | 1ULL<<63`）→ 探测超时（`_conn_id | 1ULL<<62`），三个独立定时器互不干扰
- **状态机**：`PROBE_IDLE`（正常）→ `PROBE_WAITING_PONG`（等待响应）→ `PROBE_RELEASE`（失败释放）
- **Pong 检测**：任何在 `PROBE_WAITING_PONG` 状态下收到的数据均视为有效 Pong，重置到 `PROBE_IDLE`
- **向后兼容**：`_enable_active_probe=false` 时行为与原来完全一致

### 验证记录

```
编译:   make https_server          ✓ 通过
编译:   make http_server           ✓ 通过
测试:   make test                  ✓ [  PASSED  ] 11 tests from 5 test suites ran. (16028 ms total)
```

*后续修改请继续添加到此文件。*
