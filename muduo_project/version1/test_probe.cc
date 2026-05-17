#include <gtest/gtest.h>
#include <thread>
#include <chrono>
#include <atomic>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <cstring>
#include <csignal>
#include <iostream>
#include <string>

#include "total_http.hpp"

// ==================== 单元测试 ====================

TEST(BufferTest, WriteAndRead) {
    Buffer buf;
    EXPECT_EQ(buf.ReadAbleSize(), 0);

    buf.WriteAndPush("hello", 5);
    EXPECT_EQ(buf.ReadAbleSize(), 5);

    std::string data = buf.ReadAsStringAndPop(5);
    EXPECT_EQ(data, "hello");
    EXPECT_EQ(buf.ReadAbleSize(), 0);
}

TEST(BufferTest, WriteLargeData) {
    Buffer buf;
    std::string big(5000, 'x');
    buf.WriteStringAndPush(big);
    EXPECT_EQ(buf.ReadAbleSize(), 5000);
    EXPECT_EQ(buf.ReadAsStringAndPop(5000), big);
}

TEST(HttpParseTest, GetRequestWithKeepalive) {
    HttpContext ctx;
    Buffer buf;
    buf.WriteStringAndPush("GET /hello HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
    ctx.RecvHttpRequest(&buf);

    EXPECT_EQ(ctx.RecvStatu(), RECV_HTTP_OVER);
    EXPECT_EQ(ctx.Request()._method, "GET");
    EXPECT_EQ(ctx.Request()._path, "/hello");
    EXPECT_EQ(ctx.Request()._version, "HTTP/1.1");
    EXPECT_FALSE(ctx.Request().Close());
}

TEST(HttpParseTest, PostRequestWithClose) {
    HttpContext ctx;
    Buffer buf;
    buf.WriteStringAndPush("POST /login HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello");
    ctx.RecvHttpRequest(&buf);

    EXPECT_EQ(ctx.RecvStatu(), RECV_HTTP_OVER);
    EXPECT_EQ(ctx.Request()._method, "POST");
    EXPECT_EQ(ctx.Request()._body, "hello");
    EXPECT_TRUE(ctx.Request().Close());
}

TEST(HttpParseTest, BadRequest) {
    HttpContext ctx;
    Buffer buf;
    buf.WriteStringAndPush("INVALID REQUEST LINE\r\n\r\n");
    ctx.RecvHttpRequest(&buf);
    // Should detect error
    EXPECT_GE(ctx.RespStatu(), 400);
}

// ==================== 集成测试：保活超时 ====================

class KeepaliveTest : public ::testing::Test {
protected:
    static const int TEST_PORT = 18090;
    HttpServer* _server;
    std::thread _server_thread;
    EventLoop* _baseloop;

    void SetUp() override {
        _server = new HttpServer();
        _server->EnableHttp(TEST_PORT, 30);
        _server->SetThreadCount(2);
        _server->SetKeepAliveTimeout(2);            // 保活超时 2s
        // 注意：不启用主动探测，_enable_active_probe 默认 false

        _server->Get("/hello", [](const HttpRequest& req, HttpResponse* rsp) {
            rsp->SetContent("OK", "text/plain");
        });

        _baseloop = _server->GetBaseLoop();

        _server_thread = std::thread([this]() {
            _server->Listen();
        });

        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    void TearDown() override {
        if (_server) {
            _server->Stop();
            if (_server_thread.joinable())
                _server_thread.join();
            delete _server;
            _server = nullptr;
        }
    }

    int ConnectClient() {
        int sock = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (sock < 0) return -1;

        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(TEST_PORT);
        inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

        connect(sock, (struct sockaddr*)&addr, sizeof(addr));

        fd_set wfds;
        struct timeval tv = {3, 0};
        FD_ZERO(&wfds);
        FD_SET(sock, &wfds);
        int ret = select(sock + 1, nullptr, &wfds, nullptr, &tv);
        if (ret <= 0) { close(sock); return -1; }

        int err = 0;
        socklen_t errlen = sizeof(err);
        getsockopt(sock, SOL_SOCKET, SO_ERROR, &err, &errlen);
        if (err != 0) { close(sock); return -1; }

        int flags = fcntl(sock, F_GETFL, 0);
        fcntl(sock, F_SETFL, flags & ~O_NONBLOCK);
        return sock;
    }

    std::string SendRequestAndRecv(int sock, const std::string& req, int timeout_ms = 3000) {
        size_t total = req.size();
        size_t sent = 0;
        while (sent < total) {
            ssize_t n = send(sock, req.data() + sent, total - sent, MSG_NOSIGNAL);
            if (n <= 0) {
                if (errno == EAGAIN || errno == EINTR) continue;
                return "";
            }
            sent += n;
        }

        fd_set fds;
        struct timeval tv;
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;

        std::string resp;
        char buf[4096];
        while (true) {
            FD_ZERO(&fds);
            FD_SET(sock, &fds);
            int r = select(sock + 1, &fds, nullptr, nullptr, &tv);
            if (r <= 0) break;
            ssize_t n = recv(sock, buf, sizeof(buf) - 1, 0);
            if (n <= 0) {
                if (n == 0) break;
                if (errno == EAGAIN || errno == EINTR) continue;
                break;
            }
            buf[n] = '\0';
            resp.append(buf, n);
            auto header_end = resp.find("\r\n\r\n");
            if (header_end != std::string::npos) {
                size_t body_start = header_end + 4;
                size_t content_length = 0;
                auto cl_pos = resp.find("Content-Length: ");
                if (cl_pos != std::string::npos && cl_pos < header_end) {
                    content_length = std::stoul(resp.substr(cl_pos + 16));
                }
                if (resp.size() >= body_start + content_length) break;
            }
        }
        return resp;
    }
};

// 确认保活超时后连接会被释放
TEST_F(KeepaliveTest, KeepaliveTimeoutReleasesConnection) {
    int sock = ConnectClient();
    ASSERT_GT(sock, 0);

    std::string req = "GET /hello HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
    std::string resp = SendRequestAndRecv(sock, req);
    ASSERT_FALSE(resp.empty());
    EXPECT_NE(resp.find("200 OK"), std::string::npos);
    EXPECT_NE(resp.find("Connection: keep-alive"), std::string::npos);

    // 等待超过 keepalive_timeout=2s
    std::this_thread::sleep_for(std::chrono::seconds(4));

    // 连接应已被释放 (recv 返回 0=EOF 或 -1=RST)
    char tmp[16];
    ssize_t n = recv(sock, tmp, sizeof(tmp), 0);
    EXPECT_LE(n, 0) << "未启用探测，保活超时后连接应直接释放";

    close(sock);
}

// ==================== main 入口 ====================

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
