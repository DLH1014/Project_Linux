#include "total_http.hpp"
#include <sys/signalfd.h>

#define WWWROOT "./wwwroot/"

std::string RequestStr(const HttpRequest &req) {
    std::stringstream ss;
    ss << req._method << " " << req._path << " " << req._version << "\r\n";
    for (auto &it : req._params) {
        ss << it.first << ": " << it.second << "\r\n";
    }
    for (auto &it : req._headers) {
        ss << it.first << ": " << it.second << "\r\n";
    }
    ss << "\r\n";
    ss << req._body;
    return ss.str();
}
void Hello(const HttpRequest &req, HttpResponse *rsp)
{
    rsp->SetContent(RequestStr(req), "text/plain");
}
void Login(const HttpRequest &req, HttpResponse *rsp)
{
    rsp->SetContent(RequestStr(req), "text/plain");
}
void PutFile(const HttpRequest &req, HttpResponse *rsp)
{
    std::string pathname = WWWROOT + req._path;
    Util::WriteFile(pathname, req._body);
}
void DelFile(const HttpRequest &req, HttpResponse *rsp)
{
    rsp->SetContent(RequestStr(req), "text/plain");
}

// 注册路由
void SetupRoutes(HttpServer &server) {
    // 创建业务线程池
    server.CreateThreadPool(1, 4);  // pool 1: 4 个线程，处理常规业务（Hello, Login）
    server.CreateThreadPool(2, 2);  // pool 2: 2 个线程，处理文件操作（PutFile, DelFile）

    // 异步注册：pool_id 指定使用哪个线程池
    server.Get("/hello", Hello, 1);        // Hello 在 pool 1 异步执行
    server.Post("/login", Login, 1);       // Login 在 pool 1 异步执行
    server.Put("/1234.txt", PutFile, 2);   // PutFile 在 pool 2 异步执行
    server.Delete("/1234.txt", DelFile, 2); // DelFile 在 pool 2 异步执行
}

int main(int argc, char* argv[])
{
    // 1. 加载配置文件
    ServerConfig config;
    // 默认加载 server.conf, 也可以通过命令行参数指定配置文件
    std::string conf_file = "server.conf";
    if (argc > 1) {
        conf_file = argv[1];
    }
    if (config.Load(conf_file)) {
        DBG_LOG("LOAD CONFIG: %s", conf_file.c_str());
    } else {
        DBG_LOG("USE DEFAULT CONFIG");
    }

    // 2. 创建 HTTP 服务器
    HttpServer server;
    server.EnableHttp(config);

    // 3. 注册路由
    SetupRoutes(server);

    // 4. 启用 HTTPS 支持 (从配置读取证书路径)
    std::string cert = config.GetString("ssl_cert", "cert.pem");
    std::string key = config.GetString("ssl_key", "key.pem");
    int https_port = config.GetInt("https_port", 8443);
    // server.EnableHttps(https_port, cert, key);

    // 5. 通过 signalfd 设置优雅关闭信号处理
    // 阻塞 SIGINT 和 SIGTERM, 使 signalfd 可以接收它们
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGINT);
    sigaddset(&mask, SIGTERM);
    if (sigprocmask(SIG_BLOCK, &mask, NULL) < 0) {
        ERR_LOG("sigprocmask FAILED!");
        return 1;
    }

    // 创建 signalfd
    int sigfd = signalfd(-1, &mask, SFD_NONBLOCK | SFD_CLOEXEC);
    if (sigfd < 0) {
        ERR_LOG("signalfd CREATE FAILED!");
        return 1;
    }

    // 在 baseloop 上注册 signalfd Channel，收到信号时优雅关闭
    EventLoop *baseloop = server.GetBaseLoop();
    Channel sig_channel(baseloop, sigfd);
    sig_channel.SetReadCallback([baseloop, &sigfd]() {
        struct signalfd_siginfo fdsi;
        ssize_t ret = read(sigfd, &fdsi, sizeof(fdsi));
        if (ret == sizeof(fdsi)) {
            DBG_LOG("RECEIVE SIGNAL %d, SHUTTING DOWN...", fdsi.ssi_signo);
        }
        baseloop->Stop();
    });
    sig_channel.EnableRead();

    // 6. 启动服务器（阻塞）
    DBG_LOG("SERVER STARTED ON PORT %d", config.GetInt("port", 8085));
    server.Listen();

    // 7. 服务器退出，清理资源
    DBG_LOG("SERVER SHUTDOWN COMPLETE");
    close(sigfd);

    return 0;
}
