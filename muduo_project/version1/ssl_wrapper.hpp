#ifndef __SSL_WRAPPER_H__
#define __SSL_WRAPPER_H__

// OpenSSL 核心 TLS/SSL 功能接口
#include <openssl/ssl.h>
// OpenSSL 错误信息处理
#include <openssl/err.h>
#include <string>
#include <memory>
#include <mutex>
#include <stdexcept>

/**
 * SSL异常类
 */
// 继承 C++ 标准运行时异常 std::runtime_error，统一封装 OpenSSL 所有错误
class SslException : public std::runtime_error
{
public:
    SslException(const std::string &msg) : std::runtime_error(msg) {}
};

/**
 * SSL上下文管理器
 * 单例模式，管理全局SSL上下文
 */
class SslContext
{
private:
    // OpenSSL 原生上下文指针，存储全局 SSL 配置，所有连接共享
    SSL_CTX *_ctx;

    // 私有构造函数，防止外部实例化
    SslContext() : _ctx(nullptr) {}

    // 禁用拷贝和赋值
    SslContext(const SslContext &) = delete;
    SslContext &operator=(const SslContext &) = delete;

public:
    ~SslContext()
    {
        if (_ctx)
        {
            // 自动释放 SSL 上下文，避免内存泄漏（C++ RAII 核心思想）
            SSL_CTX_free(_ctx);
            _ctx = nullptr;
        }
    }

    /**
     * 初始化SSL上下文
     * @param cert_file 证书文件路径
     * @param key_file 私钥文件路径
     * @return 成功返回true，失败返回false
     */
    bool Initialize(const std::string &cert_file, const std::string &key_file)
    {
        // 初始化OpenSSL库:加载错误信息+加密算法
        SSL_load_error_strings();
        OpenSSL_add_ssl_algorithms();

        // 创建SSL上下文，使用TLS服务器方法
        _ctx = SSL_CTX_new(TLS_server_method());
        if (!_ctx)
        {
            throw SslException("Failed to create SSL context");
        }

        // 设置安全选项:禁用SSL2/SSL3（极度不安全) 禁用压缩（防止攻击） 服务端优先选择加密套件
        SSL_CTX_set_options(_ctx, SSL_OP_NO_SSLv2 | SSL_OP_NO_SSLv3 | SSL_OP_NO_COMPRESSION | SSL_OP_CIPHER_SERVER_PREFERENCE);

        // 设置最小TLS版本为1.2
        SSL_CTX_set_min_proto_version(_ctx, TLS1_2_VERSION);

        // 设置加密套件（安全默认值） 高强度、无弱算法
        if (!SSL_CTX_set_cipher_list(_ctx, "HIGH:!aNULL:!MD5:!RC4"))
        {
            throw SslException("Failed to set cipher list");
        }

        // 加载证书和私钥
        if (SSL_CTX_use_certificate_file(_ctx, cert_file.c_str(), SSL_FILETYPE_PEM) <= 0)
        {
            throw SslException("Failed to load certificate file: " + cert_file);
        }

        if (SSL_CTX_use_PrivateKey_file(_ctx, key_file.c_str(), SSL_FILETYPE_PEM) <= 0)
        {
            throw SslException("Failed to load private key file: " + key_file);
        }

        // 验证私钥和证书匹配
        if (!SSL_CTX_check_private_key(_ctx))
        {
            throw SslException("Private key does not match certificate");
        }

        return true;
    }

    /**
     * 获取SSL上下文
     */
    SSL_CTX *Get() const
    {
        if (!_ctx)
        {
            throw SslException("SSL context not initialized");
        }
        return _ctx;
    }

    /**
     * 获取单例实例
     */
    static SslContext *Instance()
    {
        // C++11 保证函数局部静态变量初始化线程安全
        static SslContext inst;
        return &inst;
    }
};

/**
 * SSL连接包装器
 * 每个TCP连接一个实例，处理SSL握手和数据加解密
 */
class SslWrapper
{
private:
    SSL *_ssl; // OpenSSL 单个连接的SSL对象
    int _fd;   // 底层TCP套接字文件描述符
    bool _handshake_completed;  // 握手完成标志

public:
    /**
     * 构造函数
     * @param fd 文件描述符
     * @param ctx SSL上下文
     */
    SslWrapper(int fd, SSL_CTX *ctx) : _fd(fd), _handshake_completed(false)
    {
        _ssl = SSL_new(ctx);
        if (!_ssl)
        {
            throw SslException("Failed to create SSL object");
        }
        SSL_set_fd(_ssl, fd);
    }

    ~SslWrapper()
    {
        if (_ssl)
        {
            SSL_shutdown(_ssl);
            SSL_free(_ssl);
            _ssl = nullptr;
        }
    }

    // 禁止拷贝
    SslWrapper(const SslWrapper &) = delete;
    SslWrapper &operator=(const SslWrapper &) = delete;

    // 允许移动
    SslWrapper(SslWrapper &&other) noexcept
        : _ssl(other._ssl), _fd(other._fd), _handshake_completed(other._handshake_completed)
    {
        other._ssl = nullptr;
    }

    SslWrapper &operator=(SslWrapper &&other) noexcept
    {
        if (this != &other)
        {
            if (_ssl)
            {
                SSL_shutdown(_ssl);
                SSL_free(_ssl);
            }
            _ssl = other._ssl;
            _fd = other._fd;
            _handshake_completed = other._handshake_completed;
            other._ssl = nullptr;
        }
        return *this;
    }

    /**
     * 执行SSL握手
     * @return 握手结果：true成功，false需要重试
     * @note 需要在事件循环中多次调用直到握手完成
     */
    bool Handshake()
    {
        if (_handshake_completed)
        {
            return true;
        }

        int ret = SSL_accept(_ssl);
        if (ret == 1)
        {
            _handshake_completed = true;
            return true;
        }
        // 非阻塞核心：需要重试（等待套接字可读/可写）
        int err = SSL_get_error(_ssl, ret);
        if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE)
        {
            // 需要更多数据，正常情况
            return false;
        }

        // 握手错误
        char buf[256];
        ERR_error_string_n(ERR_get_error(), buf, sizeof(buf));
        throw SslException(std::string("SSL handshake failed: ") + buf);
    }

    /**
     * 读取数据（解密）
     * @param buf 缓冲区
     * @param len 缓冲区长度
     * @return 实际读取的字节数，-1表示错误，0表示连接关闭
     */
    ssize_t Read(void *buf, size_t len)
    {
        if (!_handshake_completed)
        {
            throw SslException("SSL handshake not completed");
        }

        int ret = SSL_read(_ssl, buf, len);
        if (ret > 0)
        {
            return ret;
        }

        int err = SSL_get_error(_ssl, ret);
        if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE)
        {
            // 需要更多数据或可写，正常情况
            return 0;
        }
        else if (err == SSL_ERROR_ZERO_RETURN)
        {
            // 连接关闭
            return 0;
        }
        else
        {
            // 读取错误
            return -1;
        }
    }

    /**
     * 写入数据（加密）
     * @param buf 数据缓冲区
     * @param len 数据长度
     * @return 实际写入的字节数，-1表示错误
     */
    ssize_t Write(const void *buf, size_t len)
    {
        if (!_handshake_completed)
        {
            throw SslException("SSL handshake not completed");
        }

        int ret = SSL_write(_ssl, buf, len);
        if (ret > 0)
        {
            return ret;
        }

        int err = SSL_get_error(_ssl, ret);
        if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE)
        {
            // 需要可读或可写，正常情况
            return 0;
        }
        else
        {
            // 写入错误
            return -1;
        }
    }

    /**
     * 检查握手是否完成
     */
    bool HandshakeCompleted() const
    {
        return _handshake_completed;
    }

    /**
     * 获取底层SSL对象（仅供内部使用）
     */
    SSL *GetSsl() const { return _ssl; }
};

#endif // __SSL_WRAPPER_H__