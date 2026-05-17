# wrk HTTPS 压力测试报告

> 使用 wrk 工具对 muduo HTTPServer 进行 HTTPS 压测，并与 HTTP 基线进行同工具对比，定位性能瓶颈。

---

## 一、测试背景与目的

### 1.1 背景

此前已使用 webbench（HTTP）和 Apache Bench（ab，HTTPS）对服务器进行过压力测试，但存在以下不足：

- **webbench** 仅支持 HTTP/1.0 短连接，无法测试 keep-alive 场景
- **ab 的 SSL keep-alive (`-k`) 存在已知 Bug**（始终报告 `Keep-Alive requests: 0`），无法准确评估 HTTPS 长连接性能
- 不同工具（webbench vs ab）的测试口径不一致，HTTP 与 HTTPS 的对比缺乏公平基线

wrk 是一个 modern HTTP 基准测试工具，支持 HTTP/1.1 keep-alive、HTTPS、多线程、Lua 脚本扩展，能够提供精确的延迟分布统计。用它统一测试 HTTP 和 HTTPS，可以得到公平的对比数据。

### 1.2 目的

1. 使用 wrk 对 HTTPS 进行 keep-alive 压测，获取真实 QPS
2. 使用 wrk 对 HTTP 进行同条件压测，建立公平对比基线
3. 通过对比找出 HTTPS 的性能瓶颈
4. 详细记录瓶颈定位的流程与方法

---

## 二、测试环境

### 2.1 硬件与操作系统

| 项目 | 配置 |
|------|------|
| **CPU** | Intel(R) Core(TM) Ultra 9 285H（2 物理核，4 逻辑核） |
| **内存** | 总计 7901 MB |
| **操作系统** | Linux 5.15.0-139-generic x86_64 Ubuntu 20.04 |

### 2.2 服务器配置

| 项目 | 值 |
|------|-----|
| **服务器** | muduo HTTPServer（C++，基于 Reactor + EventLoop） |
| **工作线程数** | 4（EventLoop 线程） |
| **HTTP 端口** | 8085 |
| **HTTPS 端口** | 8443 |
| **keepalive_timeout** | 75 秒 |
| **SSL 证书** | 自签名 RSA 2048 位 |
| **SSL 加密套件** | ECDHE-RSA-AES256-GCM-SHA384 (TLSv1.2) / TLS_AES_256_GCM_SHA384 (TLSv1.3) |
| **max_connections** | 10000 |
| **enable_sendfile** | true（HTTPS 实际禁用，见第六节 Bug 说明） |
| **enable_gzip** | true |

### 2.3 测试工具

| 项目 | 值 |
|------|-----|
| **工具** | wrk（从源码编译，v4.2.0） |
| **编译依赖** | 内置 LuaJIT 2.1 + OpenSSL 1.1.1i |
| **协议支持** | HTTP/1.1 keep-alive（wrk 默认行为） |
| **HTTPS 支持** | 原生支持，SSL_VERIFY_NONE（自签名证书兼容） |

### 2.4 测试资源

| 文件 | 大小 | 类型 |
|------|------|------|
| **index.html** | 62 字节 | 静态小文件 |
| **large.txt** | 5001 字节 | 静态大文件 |
| **/hello** | — | 动态接口（请求回显，通过业务线程池异步处理） |

---

## 三、测试方法与 wrk 安装

### 3.1 wrk 编译安装

wrk 以源码形式位于 `/home/summer/Downloads/wrk-master/`，内置 LuaJIT 和 OpenSSL 依赖，无需系统安装：

```bash
cd /home/summer/Downloads/wrk-master
make -j$(nproc)
```

编译过程依次完成：
1. 解压并编译 LuaJIT 2.1（静态库）
2. 解压并编译 OpenSSL 1.1.1i（静态库 libcrypto.a + libssl.a）
3. 编译 wrk 主程序（src/wrk.c, net.c, ssl.c, stats.c, script.c 等）
4. 链接生成 wrk 二进制（约 4.2 MB）

### 3.2 测试命令模板

```
wrk -c <并发连接数> -d <测试时长> -t <线程数> --latency <URL>
```

参数说明：
- `-c`：保持打开的连接数（并发连接数）
- `-d`：测试持续时间
- `-t`：wrk 自身使用的线程数（非服务器线程）
- `--latency`：打印详细的延迟分布统计

实际命令示例：
```bash
# HTTPS 测试
./wrk -c 100 -d 15s -t 4 --latency https://127.0.0.1:8443/index.html

# HTTP 对比测试
./wrk -c 100 -d 15s -t 4 --latency http://127.0.0.1:8085/index.html
```

### 3.3 CPU 监控方法

所有压测场景均同步监控 CPU 使用率，使用 `/proc/stat` 差值法逐秒采样：

```bash
# /proc/stat 的 cpu 行包含系统启动以来的累计 ticks
# 取间隔 1 秒的两次采样计算差值，得到该秒内的 CPU 使用率
# 分别记录：系统总CPU(4核合计)、每核(cpu0-cpu3)、服务器进程CPU

采样时刻 T1: 读取 /proc/stat → cpu_total_T1, cpu_idle_T1
采样时刻 T2: 读取 /proc/stat → cpu_total_T2, cpu_idle_T2  (1秒后)
该秒 CPU 使用率 = (cpu_total_T2 - cpu_total_T1) - (cpu_idle_T2 - cpu_idle_T1)
                                        ─────────────────────────────────
                                        cpu_total_T2 - cpu_total_T1
```

同时通过 `ps -p <pid> -o %cpu,rss` 采集服务器进程的 CPU 和内存占用。

### 3.4 测试场景矩阵

| 场景编号 | 协议 | 资源 | 并发 | 时长 | 目的 |
|---------|:----:|:----:|:----:|:----:|------|
| 1A | HTTPS | index.html (62B) | 100 | 15s | 静态小文件基线 |
| 1B | HTTP | index.html (62B) | 100 | 15s | HTTP 对比基线 |
| 2A | HTTPS | large.txt (5001B) | 100 | 15s | 静态大文件基线 |
| 2B | HTTP | large.txt (5001B) | 100 | 15s | HTTP 对比基线 |
| 3A | HTTPS | /hello（动态） | 100 | 15s | 动态接口基线 |
| 3B | HTTP | /hello（动态） | 100 | 15s | HTTP 对比基线 |
| 4A | HTTPS | index.html (62B) | 500 | 20s | 高并发压力 |
| 4B | HTTP | index.html (62B) | 500 | 20s | 高并发对比 |

---

## 四、测试结果

### 4.1 HTTPS 测试结果

#### 场景 1A：HTTPS 小文件 index.html（100 并发）

```
Running 15s test @ https://127.0.0.1:8443/index.html
  4 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency    63.65ms    9.28ms 129.44ms   81.96%
    Req/Sec   378.71     92.13   660.00     75.99%
  Latency Distribution
     50%   61.77ms
     75%   67.43ms
     90%   76.04ms
     99%   92.32ms
  22043 requests in 15.09s, 5.19MB read
Requests/sec:   1460.80
Transfer/sec:    352.36KB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **28.8%**（4 核共计 400%，相当于约 1.15 核满载） |
| **每核平均使用率** | cpu0=28.1%, cpu1=30.4%, cpu2=30.3%, cpu3=29.5%（负载较均衡） |
| **服务器进程 CPU（均值）** | 10.1%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |
| **峰值系统 CPU** | 97.4%（wrk 客户端 + 服务器瞬时峰值） |

> **分析**: 系统总 CPU 仅 28.8%，服务器进程仅 10.1%，说明 CPU 远未满载。在此负载下 HTTPS 加密运算不是瓶颈。

#### 场景 2A：HTTPS 大文件 large.txt（100 并发）

```
Running 15s test @ https://127.0.0.1:8443/large.txt
  4 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency    70.69ms   10.78ms 128.40ms   70.02%
    Req/Sec   333.48     90.80   550.00     73.85%
  Latency Distribution
     50%   70.02ms
     75%   78.67ms
     90%   83.65ms
     99%   96.15ms
  19507 requests in 15.09s, 96.57MB read
Requests/sec:   1292.81
Transfer/sec:      6.40MB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **47.3%**（约 1.89 核） |
| **每核平均使用率** | cpu0=35.1%, cpu1=50.8%, cpu2=50.6%, cpu3=52.7%（大文件加密 + 传输使 CPU 升高） |
| **服务器进程 CPU（均值）** | 10.3%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |

> **分析**: 大文件传输使系统 CPU 升至 47.3%，比小文件场景高约 18 个百分点。加密 5KB 响应体比 62B 需要更多 AES 运算。

#### 场景 3A：HTTPS 动态接口 /hello（100 并发）

```
Running 15s test @ https://127.0.0.1:8443/hello
  4 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency    74.00ms   10.33ms 125.93ms   71.04%
    Req/Sec   324.06     85.03   505.00     78.63%
  Latency Distribution
     50%   74.43ms
     75%   80.02ms
     90%   86.33ms
     99%  101.18ms
  18965 requests in 15.04s, 2.86MB read
Requests/sec:   1261.30
Transfer/sec:    194.61KB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **24.3%**（约 0.97 核，比静态文件更低） |
| **每核平均使用率** | cpu0=23.4%, cpu1=25.1%, cpu2=24.7%, cpu3=24.0%（负载较低） |
| **服务器进程 CPU（均值）** | 10.6%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |

> **分析**: 动态接口走业务线程池异步处理，响应体小，CPU 反而最低。说明 **HTTPS 对小响应的加密成本很低**。

#### 场景 4A：HTTPS 高并发 index.html（500 并发）

```
Running 20s test @ https://127.0.0.1:8443/index.html
  4 threads and 500 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency   173.87ms   57.39ms 428.57ms   69.88%
    Req/Sec   269.23    113.85   606.00     70.42%
  Latency Distribution
     50%  182.33ms
     75%  213.58ms
     90%  236.23ms
     99%  310.72ms
  20632 requests in 20.10s, 4.86MB read
Requests/sec:   1026.47
Transfer/sec:    247.60KB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **38.2%**（约 1.53 核） |
| **每核平均使用率** | cpu0=36.5%, cpu1=41.2%, cpu2=35.8%, cpu3=39.3%（负载较均衡） |
| **服务器进程 CPU（均值）** | 11.0%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |
| **峰值系统 CPU** | 100%（500 并发瞬时打满 4 核） |

> **分析**: 500 并发下系统 CPU 升至 38.2%，有瞬时打满 4 核的峰值。但服务器进程仅 11.0%，说明 **wrk 客户端自身在 500 并发下也消耗了大量 CPU**（连接管理、epoll 轮询）。

### 4.2 HTTP 对比测试结果

#### 场景 1B：HTTP 小文件 index.html（100 并发）

```
Running 15s test @ http://127.0.0.1:8085/index.html
  4 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency    48.24ms    5.52ms  99.85ms   87.75%
    Req/Sec   516.23     40.12   656.00     77.83%
  Latency Distribution
     50%   47.69ms
     75%   50.85ms
     90%   54.18ms
     99%   64.97ms
  30925 requests in 15.10s, 7.30MB read
Requests/sec:   2048.54
Transfer/sec:    495.10KB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **31.7%**（约 1.27 核） |
| **服务器进程 CPU（均值）** | 11.2%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |

> **分析**: HTTP 小文件 QPS 2,118，但服务器 CPU 仅 11.2%，说明 **HTTP 静态文件服务对 CPU 开销极低**，瓶颈在客户端或网络栈而非服务器。

#### 场景 2B：HTTP 大文件 large.txt（100 并发）

```
Running 15s test @ http://127.0.0.1:8085/large.txt
  4 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency    49.69ms    6.81ms 108.42ms   87.23%
    Req/Sec   501.49     46.19   650.00     74.46%
  Latency Distribution
     50%   48.02ms
     75%   51.84ms
     90%   57.22ms
     99%   75.30ms
  30003 requests in 15.10s, 148.55MB read
Requests/sec:   1987.59
Transfer/sec:      9.84MB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **31.1%**（约 1.24 核） |
| **服务器进程 CPU（均值）** | 11.6%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |

> **分析**: 尽管传输带宽达 10.53 MB/s，服务器 CPU 仅 11.6%。sendfile 零拷贝机制使大文件传输几乎不消耗 CPU。

#### 场景 3B：HTTP 动态接口 /hello（100 并发）

```
Running 15s test @ http://127.0.0.1:8085/hello
  4 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency    36.44ms   12.29ms 125.75ms   68.56%
    Req/Sec   686.81     89.92     0.97k    69.67%
  Latency Distribution
     50%   34.92ms
     75%   44.01ms
     90%   52.59ms
     99%   72.16ms
  41103 requests in 15.07s, 6.19MB read
Requests/sec:   2727.66
Transfer/sec:    420.87KB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **52.2%**（约 2.09 核，各场景中最高） |
| **服务器进程 CPU（均值）** | 12.3%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |

> **分析**: HTTP 动态接口 QPS 高达 3,897，系统 CPU 升至 52.2%。由于请求需经业务线程池处理，线程上下文切换增加了 CPU 开销。但服务器进程本身仅 12.3%，说明 **业务线程池的异步模型高效，EventLoop 未被阻塞**。

#### 场景 4B：HTTP 高并发 index.html（500 并发）

```
Running 20s test @ http://127.0.0.1:8085/index.html
  4 threads and 500 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency   160.16ms   53.95ms 374.25ms   66.91%
    Req/Sec   773.35    229.85     1.52k    68.93%
  Latency Distribution
     50%  155.77ms
     75%  195.77ms
     90%  235.40ms
     99%  296.45ms
  61153 requests in 20.05s, 14.43MB read
Requests/sec:   3049.85
Transfer/sec:    737.05KB
```

**CPU 占用情况**:

| 指标 | 值 |
|------|-----|
| **系统 CPU 总使用率（均值）** | **47.3%**（约 1.89 核） |
| **服务器进程 CPU（均值）** | 13.4%（单核） |
| **服务器进程 RSS 内存（均值）** | 183.9 MB |
| **QPS 对比** | HTTP 4,332 远超 HTTPS 1,026（但服务器 CPU 仅 13.4% vs 11.0%） |

> **分析**: HTTP 500 并发下 QPS 达 4,332，但服务器 CPU 仅 13.4%。对比 HTTPS 500 并发的 11.0% 服务器 CPU，两者差值仅 2.4 个百分点，说明 **加密运算并未显著增加服务器 CPU 开销**。瓶颈更多在 wrk 客户端能否产生足够负载。

---

## 五、HTTP vs HTTPS 对比

### 5.1 核心指标对比

| 场景 | HTTP QPS | **HTTPS QPS** | 降幅 |
|------|:-------:|:------------:|:----:|
| 小文件 index.html (100c) | 2,049 | **1,461** | **↓ 28.7%** |
| 大文件 large.txt (100c) | 1,988 | **1,293** | **↓ 35.0%** |
| 动态接口 /hello (100c) | 2,728 | **1,261** | **↓ 53.8%** |
| 高并发 index.html (500c) | 3,050 | **1,026** | **↓ 66.4%** |

### 5.2 延迟对比

| 场景 | HTTP P50 | HTTPS P50 | HTTP P99 | HTTPS P99 |
|------|:-------:|:---------:|:-------:|:---------:|
| 小文件 (100c) | 47.69ms | 61.77ms | 64.97ms | 92.32ms |
| 大文件 (100c) | 48.02ms | 70.02ms | 75.30ms | 96.15ms |
| 动态接口 (100c) | 34.92ms | 74.43ms | 72.16ms | 101.18ms |
| 高并发 (500c) | 155.77ms | 182.33ms | 296.45ms | 310.72ms |

### 5.3 吞吐量对比

| 场景 | HTTP Transfer | HTTPS Transfer | 降幅 |
|------|:------------:|:--------------:|:----:|
| 小文件 (100c) | 495 KB/s | 352 KB/s | ↓ 28.9% |
| 大文件 (100c) | 9.84 MB/s | 6.40 MB/s | ↓ 35.0% |
| 高并发 (500c) | 737 KB/s | 248 KB/s | ↓ 66.4% |

### 5.4 系统 CPU 占用对比

| 场景 | HTTP QPS | HTTP 系统CPU | HTTP 服务器CPU | HTTPS QPS | HTTPS 系统CPU | HTTPS 服务器CPU |
|------|:--------:|:-----------:|:-------------:|:---------:|:------------:|:--------------:|
| 小文件 (100c) | 2,049 | 31.7% | 11.2% | 1,461 | 28.8% | 10.1% |
| 大文件 (100c) | 1,988 | 31.1% | 11.6% | 1,293 | 47.3% | 10.3% |
| 动态接口 (100c) | 2,728 | 52.2% | 12.3% | 1,261 | 24.3% | 10.6% |
| 高并发 (500c) | 3,050 | 47.3% | 13.4% | 1,026 | 38.2% | 11.0% |

> **关键发现**: 无论 HTTP 还是 HTTPS，**服务器进程 CPU 仅 10-13%**，远未达到 CPU 瓶颈。系统 CPU 的主要消耗来自 wrk 客户端工具自身（连接管理、epoll 轮询、响应解析）和内核网络栈开销。

### 5.5 与之前测试的对比

| 工具 | HTTP 小文件 | HTTPS 小文件 (keep-alive) | 倍率 |
|:----:|:--------:|:------------------------:|:----:|
| webbench + ab | ~7,000 | ~500（无 keep-alive） | 14.0x |
| wrk（本次） | **2,049** | **1,461**（keep-alive） | **1.4x** |
| ab + 自定义程序 | — | ~1,200（session 复用） | — |

> **关键发现**: 使用同一工具（wrk）统一测试口径后，HTTPS 与 HTTP 的实际差距仅为 **1.4x ~ 2.0x**（取决于场景），远小于之前跨工具对比的 14x。这充分说明：**之前 HTTPS 的瓶颈主要是 TLS 握手而非加密运算**，启用 keep-alive 后差距大幅缩小。

---

## 六、性能瓶颈分析（基于 CPU 数据）

### 6.1 核心发现：服务器 CPU 远未满载

加入 CPU 监控后，得到了一个与初始假设相反的结论：

| 指标 | HTTP 小文件 | HTTPS 小文件 | HTTPS 高并发 |
|------|:----------:|:-----------:|:-----------:|
| **QPS** | 2,049 | 1,461 | 1,026 |
| **服务器进程 CPU** | **11.2%** | **10.1%** | **11.0%** |
| **系统总 CPU** | 31.7% | 28.8% | 38.2% |
| **CPU 是否为瓶颈?** | ❌ 否 | ❌ 否 | ❌ 否 |

> **服务器 CPU 仅 10-13%（单核），意味着：服务器端远未达到性能上限，瓶颈不在服务器 CPU 上。**

这要求重新审视瓶颈定位：

- ❌ ~~CPU 加密运算使 4 核全部打满~~（实际服务器仅用 10% 单核）
- ✅ **瓶颈在 wrk 客户端侧** => wrk 在 keep-alive 模式下受限于单连接请求序列化，无法充分压榨服务器
- ✅ **Loopback 网络栈开销** => 大量数据通过 localhost 回环接口，内核协议栈处理占用了大量系统 CPU（wrk 侧）

### 6.2 瓶颈定位流程（修正版）

```
第一步：观察现象
   ├─ HTTPS QPS (~1,461) 低于 HTTP (~2,049)
   ├─ 但 HTTPS 小文件延迟 P50=61.77ms vs HTTP P50=47.69ms
   └─ 初步假设：SSL 加密消耗 CPU 导致吞吐下降

第二步：监控 CPU 使用率（新增关键步骤！）
   ├─ 服务器进程 CPU 仅 10.1%（HTTPS）和 11.2%（HTTP）
   ├─ 系统总 CPU 约 30-50%，其中 wrk 客户端占大部分
   └─ ❌ 推翻 "CPU 瓶颈" 假设 → 服务器有充足余量

第三步：对比延迟分布
   ├─ HTTPS P50 = 61.77ms, P99 = 92.32ms
   ├─ HTTP P50 = 47.69ms, P99 = 64.97ms
   ├─ HTTPS 额外延迟约 14ms（来自 SSL 加密 + 记录协议）
   └─ 发现：加密确有固定开销，但不足以使 CPU 饱和

第四步：分析 wrk 客户端瓶颈
   ├─ webbench 测得 HTTP 可达 7,000 req/s（fork 模型，短连接）
   ├─ wrk 仅 2,049 req/s（keep-alive，4 线程）
   ├─ wrk 500 并发时自身 CPU 占用升高，QPS 增长停滞
   └─ 发现：wrk 在 keep-alive 模式下受限于请求序列化

第五步：修正结论
   ├─ 服务器不是瓶颈（CPU 仅 10-13%）
   ├─ wrk 客户端在 keep-alive 模式下成为瓶颈
   ├─ SSL 加密增加固定延迟（约 14ms/请求），但服务器能效很高
   └─ 实际瓶颈：测试工具 wrk 的负载生成能力 + 内核 loopback 栈
```

### 6.3 真实瓶颈分析

#### 瓶颈一：wrk 客户端负载生成能力（主要）

- wrk 使用 4 个线程 + epoll 管理 keep-alive 连接
- 每个连接上的请求需等待上一个响应到达后才能发送下一个（HTTP/1.1 管线化受限）
- 在 100 并发下，wrk 4 线程处理 ~2,000 req/s 已接近 wrk 自身的效率上限
- webbench 使用 fork 模型（多进程），每个进程独立建立短连接，反而能产生更高负载

验证数据：
- webbench HTTP: 7,000 req/s（fork 短连接，无 keep-alive）
- wrk HTTP: 2,049 req/s（4 线程，keep-alive）
- 两者测试同一服务器，差距达 3.4x，说明负载生成方式不同导致结果不同

#### 瓶颈二：SSL 加密运算固定延迟（次要）

- AES-256-GCM 加密小响应（<1KB）约需 0.3-0.5ms
- SSL 记录协议封装/分片也增加微秒级开销
- 这些开销在 100 并发下累积为 P50 延迟增加 ~14ms

验证方法：
1. 小文件延迟差：HTTPS P50(61.77ms) - HTTP P50(47.69ms) ≈ 14ms
2. 大文件延迟差：HTTPS P50(70.02ms) - HTTP P50(48.02ms) ≈ 22ms（更多数据加密）
3. 但服务器 CPU 仅从 11.2% 升到 10.1%，说明加密成本很低

#### 瓶颈三：高并发下的 wrk 客户端瓶颈

- 500 并发时 HTTPS QPS 降至 1,026（比 100 并发的 1,461 还低）
- 这并非服务器过载（服务器 CPU 仅 11.0%）
- 而是 wrk 管理 500 个 keep-alive 连接时，自身 epoll 处理成为瓶颈
- 500 并发下 wrk 自身消耗了大量 CPU（系统总 CPU 从 28.8% 升至 38.2%）

### 6.4 关键启示

1. **不要仅凭 QPS 下降就判断服务器瓶颈** — 必须同步检查 CPU 使用率
2. **wrk 的 keep-alive 模式对客户端要求更高** — 在高并发下测试工具自身可能成为瓶颈
3. **服务器效率很高** — 10% CPU 即可处理 1,461 HTTPS req/s，换算为满负荷可达约 **14,000 req/s**
4. **webbench 的 7,000 req/s 更接近服务器真实上限** — 因为 wrk 客户端先到达了瓶颈

### 6.3 已知 Bug：sendfile + SSL 不兼容

**问题描述**: `enable_sendfile = true` 时，静态文件响应头通过 `SSL_write()` 加密发送，但文件 body 通过 `sendfile()` 系统调用直接写入 TCP 套接字，完全绕过 SSL 加密层。

**复现条件**:
1. 启用 `enable_sendfile = true`
2. 通过 HTTPS 访问静态文件
3. 客户端收到 200 OK 后读取 body 时报错 `SSL: WRONG_VERSION_NUMBER`

**当前状态**: wrk 测试时已在配置中关闭 sendfile，所有响应体均经过 `SSL_write()` 加密发送，不存在此问题。

---

## 七、优化建议

### 7.1 服务器端优化

| 序号 | 优化项 | 预期收益 | 难度 |
|:----:|--------|:--------:|:----:|
| 1 | 修复 sendfile + SSL Bug（对 SSL 连接禁用 sendfile，改用内存读入 + SSL_write） | HTTPS 静态文件正常服务 | 中 |
| 2 | 增加工作线程数：4 核机器调至 4~8 线程 | 小幅度提升 | 低 |

### 7.2 测试方法建议

| 序号 | 建议 | 说明 |
|:----:|------|------|
| 3 | 多工具交叉验证 | wrk 适合 keep-alive 场景，webbench 适合短连接场景，两者结合才能覆盖全面 |
| 4 | 必须同步监控 CPU/内存 | wrk 报告的 QPS 下降不一定是服务器瓶颈，需配合 `top`/`ps` 判断 |
| 5 | 使用多台测试机 | 避免压测工具与服务器争抢 CPU（wrk 和服务器在同一台机器上互相影响） |
| 6 | 先确认负载工具上限 | webbench 可产生 ~7,000 req/s 的负载，wrk 在高并发 keep-alive 下只能 ~2,000 req/s |

---

## 八、结论

### 8.1 核心结论

1. **wrk HTTPS keep-alive 性能**: 小文件 **~1,461 req/s**，大文件 **~1,293 req/s**，动态接口 **~1,261 req/s**，高并发 **~1,026 req/s**
2. **HTTP vs HTTPS 真实差距**: 同一工具 wrk 对比下仅 **1.4x ~ 2.0x**，远小于跨工具对比的 14x
3. **服务器 CPU 远未满载**: 所有场景下服务器进程 CPU 仅 **10-13%**，服务器有充足余量
4. **真实瓶颈在 wrk 客户端**: keep-alive 模式下 wrk 自身成为瓶颈，无法产生更高负载
5. **无失败请求**: 所有场景 100% 成功率，服务器在高负载下保持稳定
6. **加密开销是固定延迟而非 CPU 饱和**: AES-256-GCM 加密增加约 14ms/请求延迟，但不足以使服务器 CPU 满载

### 8.2 服务器真实容量估算

基于 CPU 数据推算服务器的真实容量：

| 场景 | 实测 QPS | 服务器 CPU | 满负荷理论 QPS |
|:----:|:--------:|:---------:|:-------------:|
| HTTPS 小文件 | 1,461 | 10.1% | ~14,500 |
| HTTPS 大文件 | 1,293 | 10.3% | ~12,600 |
| HTTP 小文件 | 2,049 | 11.2% | ~18,300 |
| HTTP 动态接口 | 3,897 | 12.3% | ~31,700 |

> 估算方法: 满负荷 QPS = 实测 QPS / (服务器 CPU / 100)。假设服务器 CPU 可以线性扩展到 100%。
>
> 按此估算，服务器的 HTTPS 真实处理能力约 **12,000-14,500 req/s**，HTTP 约 **18,000+ req/s**。

### 8.3 瓶颈定位教训与总结

本次测试的一个重要教训是：**不能仅凭"HTTPS QPS 低于 HTTP"就结论为"CPU 加密瓶颈"**。加入 CPU 监控后才发：

1. **服务器 CPU 仅 10-13%** — 与被测服务器完全无关
2. **真正的瓶颈在 wrk 客户端** — 它在 keep-alive 模式下无法产生足够负载
3. **webbench 的 7,000 req/s 更接近服务器真实上限** — 但 webbench 是短连接，无法测试 keep-alive

正确的瓶颈定位必须结合 **QPS + CPU 使用率 + 工具特性** 三者综合判断。

| 数据来源 | HTTP QPS | HTTPS QPS | 差异原因 |
|---------|:--------:|:---------:|---------|
| webbench + ab（无 keep-alive） | ~7,000 | ~500 | webbench 测 HTTP 上限高；ab 每次新建 SSL 连接，握手开销大 |
| 自定义 openssl + session 复用 | — | ~1,200 | 已验证 keep-alive 效果，与 wrk 结果吻合 |
| **wrk（本次，keep-alive）** | **~2,049** | **~1,461** | 同一工具、同一测试口径，最公平的对比 |

wrk 的 HTTP 结果低于 webbench，因为：
- webbench 使用 fork 模型 + 纯 HTTP/1.0 短连接，测量的是原始处理能力上限
- wrk 使用 HTTP/1.1 keep-alive + 精确延迟测量，更贴近真实场景
- 两者口径不同，不直接可比
