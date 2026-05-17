# BitMQ - 轻量级消息队列

基于 muduo 网络库和 Protocol Buffers 实现的消息队列中间件，支持直连、扇出、主题、广播等多种交换模式。

## 目录结构

```
├── mqserver/          # 消息队列服务端
├── mqclient/          # C++ 客户端 SDK
├── mqcommon/          # 公共组件（protobuf 定义、工具类）
├── mq_web_control/    # Web 控制面板（Flask）
├── tests/             # 集成测试和压力测试
├── docs/              # 设计文档
└── data/              # 运行时数据（已 gitignore）
```

## 依赖安装

### 1. 系统依赖

```bash
# Ubuntu / Debian
sudo apt-get install -y \
    build-essential \
    cmake \
    libsqlite3-dev \
    libgtest-dev \
    libz-dev \
    python3 python3-pip

pip3 install flask
```

### 2. muduo 网络库

从源码编译安装：

```bash
git clone https://github.com/chenshuo/muduo.git /tmp/muduo
cd /tmp/muduo
./build.sh -j$(nproc)
```

编译完成后，头文件在 `build/release-cpp11/include`，库文件在 `build/release-cpp11/lib`。

### 3. Protocol Buffers（版本 ≥ 3.0）

```bash
# 方式一：apt 安装
sudo apt-get install -y libprotobuf-dev protobuf-compiler

# 方式二：从源码编译
git clone -b v3.20.2 https://github.com/protocolbuffers/protobuf.git /tmp/protobuf
cd /tmp/protobuf
./autogen.sh
./configure
make -j$(nproc)
sudo make install
sudo ldconfig
```

## 编译

将上述依赖安装到 `mqtihrd/` 目录（或通过软链接 `mqthird` 指向），结构如下：

```
mqtihrd/
├── include/           # muduo 头文件
├── muduo-master/      # muduo 源码（含 codec 示例）
├── protobuf-3.20.2/   # protobuf 源码
└── build/
    └── release-cpp11/
        └── lib/       # 编译好的 .a / .so 文件
```

然后构建服务端和客户端：

```bash
# 编译服务端
cd mqserver && make

# 编译客户端
cd mqclient && make
```

## 运行

```bash
# 启动服务端
./mqserver/mqserver

# Web 控制面板（可选）
cd mq_web_control && python3 bridge_server.py
```
