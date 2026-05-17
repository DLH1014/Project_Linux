# HTTP/HTTPS 并行优化方案

## 问题一：HTTP 与 HTTPS 资源争抢

### 现象

HTTPS 的 TLS/SSL 加解密是 CPU 密集型操作，在与 HTTP 共享 CPU 核心时，会抢占 HTTP 的时间片，导致 HTTP 请求延迟升高。当前项目中，HTTP 主 Reactor 跑在主线程，HTTPS 主 Reactor 跑在分离线程，但 OS 调度器不感知协议差异，两者仍可能在同一核心上争抢。

### 解决方案：CPU 绑核

给子 Reactor 线程绑定指定 CPU 核心，使 HTTP 和 HTTPS 的线程物理隔离。

#### 改动 1：LoopThread 支持绑核

文件：`total_server.hpp`

```cpp
class LoopThread {
private:
    std::mutex _mutex;
    std::condition_variable _cond;
    EventLoop *_loop;
    std::thread _thread;
    int _cpu_id;  // 新增：绑定的 CPU 核号，-1 表示不绑定

    void ThreadEntry() {
        // 新增：线程启动后立即绑核
        if (_cpu_id >= 0) {
            cpu_set_t cpuset;
            CPU_ZERO(&cpuset);
            CPU_SET(_cpu_id, &cpuset);
            pthread_setaffinity_np(_thread.native_handle(),
                                   sizeof(cpu_set_t), &cpuset);
        }
        EventLoop loop;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _loop = &loop;
            _cond.notify_all();
        }
        loop.Start();
    }

public:
    // 构造时接收 cpu_id，默认 -1 不绑定
    LoopThread(int cpu_id = -1)
        : _loop(NULL), _cpu_id(cpu_id),
          _thread(std::thread(&LoopThread::ThreadEntry, this)) {}

    ~LoopThread() {
        if (_thread.joinable())
            _thread.detach();
    }

    EventLoop *GetLoop() { /* 不变 */ }
};
```

#### 改动 2：LoopThreadPool 支持按起始核号分配

文件：`total_server.hpp`

```cpp
class LoopThreadPool {
private:
    int _thread_count;
    int _next_idx;
    int _base_cpu_id;   // 新增：起始 CPU 核号
    EventLoop *_baseloop;
    std::vector<LoopThread*> _threads;
    std::vector<EventLoop *> _loops;

public:
    LoopThreadPool(EventLoop *baseloop)
        : _thread_count(0), _next_idx(0), _base_cpu_id(-1),
          _baseloop(baseloop) {}

    // 新增：设置绑核起始编号
    void SetCpuAffinityBase(int base_cpu_id) { _base_cpu_id = base_cpu_id; }

    void Create() {
        if (_thread_count > 0) {
            _threads.resize(_thread_count);
            _loops.resize(_thread_count);
            for (int i = 0; i < _thread_count; i++) {
                int cpu = (_base_cpu_id >= 0) ? (_base_cpu_id + i) : -1;
                _threads[i] = new LoopThread(cpu);  // 传入 cpu_id
                _loops[i] = _threads[i]->GetLoop();
            }
        }
    }

    // NextLoop(), StopAll() 不变
};
```

#### 改动 3：TcpServer 透传绑核配置

文件：`total_server.hpp`

```cpp
class TcpServer {
    // ...
public:
    void SetCpuAffinityBase(int base_cpu_id) {
        _pool.SetCpuAffinityBase(base_cpu_id);
    }
    // ...
};
```

---

## 问题二：HTTPS 连带启动 HTTP

### 现象

当前 `HttpServer` 的 `_server` 是 `TcpServer` 的直接成员，构造时就必须传入端口，`Listen()` 中无条件启动。即使只想要 HTTPS，HTTP 端口也一定会打开。这带来了三个问题：

1. **无法部署纯 HTTPS 服务**：必须额外开一个 HTTP 端口，增加攻击面
2. **资源浪费**：HTTP 的 EventLoop、Acceptor、定时器即使无人连接也在运行
3. **语义耦合**：类名 HttpServer 隐含"必须提供 HTTP"

### 解决方案：将 HTTP 和 HTTPS 改为独立可选

核心思路：将 `_server` 从直接成员改为 `unique_ptr`，由 `EnableHttp()` / `EnableHttps()` 按需创建。

#### 改动：HttpServer 重构

文件：`total_http.hpp`

```cpp
class HttpServer {
private:
    std::unique_ptr<TcpServer> _server;         // 改为指针，初始为空
    std::unique_ptr<TcpServer> _https_server;
    std::thread _https_thread;
    // ... 其他成员不变

public:
    // 默认构造，不创建任何 TcpServer
    HttpServer() : _max_body_size(0), _enable_gzip(false),
                   _gzip_threshold(1024), _enable_sendfile(false),
                   _keepalive_timeout(75) {}

    // 启用 HTTP
    void EnableHttp(int port, int timeout = DEFALT_TIMEOUT) {
        _server.reset(new TcpServer(port));
        _server->EnableInactiveRelease(timeout);
        _server->SetConnectedCallback(
            std::bind(&HttpServer::OnConnected, this, std::placeholders::_1));
        _server->SetMessageCallback(
            std::bind(&HttpServer::OnMessage, this,
                      std::placeholders::_1, std::placeholders::_2));
    }

    // 从配置启用 HTTP
    void EnableHttp(const ServerConfig &config) {
        int port = config.GetInt("port", 8085);
        EnableHttp(port, config.GetInt("timeout", DEFALT_TIMEOUT));

        _server->SetThreadCount(config.GetInt("thread_count", 3));
        _server->SetMaxConnections(config.GetInt("max_connections", 10000));

        // CPU 绑核：HTTP 线程从核 0 开始
        _server->SetCpuAffinityBase(config.GetInt("http_cpu_base", 0));

        if (config.GetBool("tcp_keepalive", false)) {
            _server->EnableTcpKeepAlive(
                config.GetInt("tcp_keepidle", 60),
                config.GetInt("tcp_keepintvl", 10),
                config.GetInt("tcp_keepcnt", 3));
        }

        _max_body_size = config.GetInt("max_body_size", 0);
        _keepalive_timeout = config.GetInt("keepalive_timeout", 75);
    }

    // 启用 HTTPS
    void EnableHttps(int port, const std::string &cert_file,
                     const std::string &key_file) {
        SslContext::Instance()->Initialize(cert_file, key_file);
        _https_server.reset(new TcpServer(port));
        _https_server->EnableSsl();
        _https_server->EnableInactiveRelease(DEFALT_TIMEOUT);
        _https_server->SetConnectedCallback(
            std::bind(&HttpServer::OnConnected, this, std::placeholders::_1));
        _https_server->SetMessageCallback(
            std::bind(&HttpServer::OnMessage, this,
                      std::placeholders::_1, std::placeholders::_2));

        // CPU 绑核：HTTPS 线程从后半部分核开始，避免争抢
        _https_server->SetCpuAffinityBase(
            config.GetInt("https_cpu_base",
                          std::thread::hardware_concurrency() / 2));
    }

    // Listen：按需启动
    void Listen() {
        if (_server) {
            _server->Start();
        }

        if (_https_server) {
            _https_thread = std::thread([](TcpServer *s) {
                s->Start();
            }, _https_server.get());
            _https_thread.detach();
        }
    }

    EventLoop *GetBaseLoop() {
        return _server ? _server->GetBaseLoop()
                       : _https_server->GetBaseLoop();
    }

    void Stop() {
        _thread_pools.clear();
        if (_server) _server->Stop();
        if (_https_server) _https_server->Stop();
    }
};
```

---

## 使用示例

### 纯 HTTP

```cpp
HttpServer server;
server.EnableHttp(8080);
server.Listen();
```

### 纯 HTTPS

```cpp
HttpServer server;
server.EnableHttps(443, "cert.pem", "key.pem");
server.Listen();
```

### HTTP + HTTPS 并行（绑核隔离）

```cpp
HttpServer server;
server.EnableHttp(8080);                          // HTTP: 默认核 0 开始
server.EnableHttps(8443, "cert.pem", "key.pem"); // HTTPS: 核 N/2 开始
server.Listen();
```

### 从配置文件启动

```cpp
ServerConfig config;
config.Load("server.conf");
HttpServer server;
server.EnableHttp(config);     // 按需启 HTTP
if (config.GetBool("enable_https", false)) {
    server.EnableHttps(config.GetInt("https_port", 8443),
                       config.GetString("ssl_cert", "cert.pem"),
                       config.GetString("ssl_key", "key.pem"));
}
server.Listen();
```

### server.conf 配置

```ini
# HTTP 配置
port = 8080
http_cpu_base = 0

# HTTPS 配置
enable_https = true
https_port = 8443
ssl_cert = cert.pem
ssl_key = key.pem
https_cpu_base = 4

# 公共配置
thread_count = 4
timeout = 300
keepalive_timeout = 75
tcp_keepalive = true
```

---

## 改动总结

| 文件 | 改动内容 | 新增行数 |
|------|---------|---------|
| `total_server.hpp` | LoopThread 构造加 cpu_id，ThreadEntry 中绑核 | ~8 |
| `total_server.hpp` | LoopThreadPool 加 _base_cpu_id 和 SetCpuAffinityBase() | ~10 |
| `total_server.hpp` | TcpServer 透传 SetCpuAffinityBase() | ~3 |
| `total_http.hpp` | _server 改为 unique_ptr，构造改为默认构造 | ~5 |
| `total_http.hpp` | 新增 EnableHttp()/EnableHttp(config) | ~25 |
| `total_http.hpp` | EnableHttps() 增加绑核配置 | ~3 |
| `total_http.hpp` | Listen() 增加条件判断 | ~5 |

### 收益

- **CPU 隔离**：HTTP 和 HTTPS 线程跑在不同核心上，互不抢占
- **协议解耦**：支持 HTTP-only、HTTPS-only、双协议并行三种模式
- **最小侵入**：不改动 EventLoop、Channel、Connection 等底层模块
- **向后兼容**：原有构造方式可通过 EnableHttp() 等价迁移
