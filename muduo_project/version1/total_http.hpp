#include <iostream>
#include <fstream>
#include <string>
#include <vector>
#include <queue>
#include <unordered_map>
#include <regex>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <sys/stat.h>
#include <ctime>
#include <sstream>
#include "total_server.hpp"
#include "config.hpp"
#include "compressor.hpp"

#define DEFALT_TIMEOUT 300

std::unordered_map<int, std::string> _statu_msg = {
    {100, "Continue"},
    {101, "Switching Protocol"},
    {102, "Processing"},
    {103, "Early Hints"},
    {200, "OK"},
    {201, "Created"},
    {202, "Accepted"},
    {203, "Non-Authoritative Information"},
    {204, "No Content"},
    {205, "Reset Content"},
    {206, "Partial Content"},
    {207, "Multi-Status"},
    {208, "Already Reported"},
    {226, "IM Used"},
    {300, "Multiple Choice"},
    {301, "Moved Permanently"},
    {302, "Found"},
    {303, "See Other"},
    {304, "Not Modified"},
    {305, "Use Proxy"},
    {306, "unused"},
    {307, "Temporary Redirect"},
    {308, "Permanent Redirect"},
    {400, "Bad Request"},
    {401, "Unauthorized"},
    {402, "Payment Required"},
    {403, "Forbidden"},
    {404, "Not Found"},
    {405, "Method Not Allowed"},
    {406, "Not Acceptable"},
    {407, "Proxy Authentication Required"},
    {408, "Request Timeout"},
    {409, "Conflict"},
    {410, "Gone"},
    {411, "Length Required"},
    {412, "Precondition Failed"},
    {413, "Payload Too Large"},
    {414, "URI Too Long"},
    {415, "Unsupported Media Type"},
    {416, "Range Not Satisfiable"},
    {417, "Expectation Failed"},
    {418, "I'm a teapot"},
    {421, "Misdirected Request"},
    {422, "Unprocessable Entity"},
    {423, "Locked"},
    {424, "Failed Dependency"},
    {425, "Too Early"},
    {426, "Upgrade Required"},
    {428, "Precondition Required"},
    {429, "Too Many Requests"},
    {431, "Request Header Fields Too Large"},
    {451, "Unavailable For Legal Reasons"},
    {501, "Not Implemented"},
    {502, "Bad Gateway"},
    {503, "Service Unavailable"},
    {504, "Gateway Timeout"},
    {505, "HTTP Version Not Supported"},
    {506, "Variant Also Negotiates"},
    {507, "Insufficient Storage"},
    {508, "Loop Detected"},
    {510, "Not Extended"},
    {511, "Network Authentication Required"}};

std::unordered_map<std::string, std::string> _mime_msg = {
    {".aac", "audio/aac"},
    {".abw", "application/x-abiword"},
    {".arc", "application/x-freearc"},
    {".avi", "video/x-msvideo"},
    {".azw", "application/vnd.amazon.ebook"},
    {".bin", "application/octet-stream"},
    {".bmp", "image/bmp"},
    {".bz", "application/x-bzip"},
    {".bz2", "application/x-bzip2"},
    {".csh", "application/x-csh"},
    {".css", "text/css"},
    {".csv", "text/csv"},
    {".doc", "application/msword"},
    {".docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
    {".eot", "application/vnd.ms-fontobject"},
    {".epub", "application/epub+zip"},
    {".gif", "image/gif"},
    {".htm", "text/html"},
    {".html", "text/html"},
    {".ico", "image/vnd.microsoft.icon"},
    {".ics", "text/calendar"},
    {".jar", "application/java-archive"},
    {".jpeg", "image/jpeg"},
    {".jpg", "image/jpeg"},
    {".js", "text/javascript"},
    {".json", "application/json"},
    {".jsonld", "application/ld+json"},
    {".mid", "audio/midi"},
    {".midi", "audio/x-midi"},
    {".mjs", "text/javascript"},
    {".mp3", "audio/mpeg"},
    {".mpeg", "video/mpeg"},
    {".mpkg", "application/vnd.apple.installer+xml"},
    {".odp", "application/vnd.oasis.opendocument.presentation"},
    {".ods", "application/vnd.oasis.opendocument.spreadsheet"},
    {".odt", "application/vnd.oasis.opendocument.text"},
    {".oga", "audio/ogg"},
    {".ogv", "video/ogg"},
    {".ogx", "application/ogg"},
    {".otf", "font/otf"},
    {".png", "image/png"},
    {".pdf", "application/pdf"},
    {".ppt", "application/vnd.ms-powerpoint"},
    {".pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"},
    {".rar", "application/x-rar-compressed"},
    {".rtf", "application/rtf"},
    {".sh", "application/x-sh"},
    {".svg", "image/svg+xml"},
    {".swf", "application/x-shockwave-flash"},
    {".tar", "application/x-tar"},
    {".tif", "image/tiff"},
    {".tiff", "image/tiff"},
    {".ttf", "font/ttf"},
    {".txt", "text/plain"},
    {".vsd", "application/vnd.visio"},
    {".wav", "audio/wav"},
    {".weba", "audio/webm"},
    {".webm", "video/webm"},
    {".webp", "image/webp"},
    {".woff", "font/woff"},
    {".woff2", "font/woff2"},
    {".xhtml", "application/xhtml+xml"},
    {".xls", "application/vnd.ms-excel"},
    {".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
    {".xml", "application/xml"},
    {".xul", "application/vnd.mozilla.xul+xml"},
    {".zip", "application/zip"},
    {".3gp", "video/3gpp"},
    {".3g2", "video/3gpp2"},
    {".7z", "application/x-7z-compressed"}};

class Util
{
public:
    // 字符串分割函数,将src字符串按照sep字符进行分割，得到的各个字串放到arry中，最终返回字串的数量
    static size_t Split(const std::string &src, const std::string &sep, std::vector<std::string> *arry)
    {
        size_t offset = 0;
        // 有10个字符，offset是查找的起始位置，范围应该是0~9，offset==10就代表已经越界了
        while (offset < src.size())
        {
            size_t pos = src.find(sep, offset); // 在src字符串偏移量offset处，开始向后查找sep字符/字串，返回查找到的位置
            if (pos == std::string::npos)
            { // 没有找到特定的字符
                // 将剩余的部分当作一个字串，放入arry中
                if (pos == src.size())
                    break;
                arry->push_back(src.substr(offset));
                return arry->size();
            }
            if (pos == offset)
            {
                offset = pos + sep.size();
                continue; // 当前字串是一个空的，没有内容
            }
            arry->push_back(src.substr(offset, pos - offset));
            offset = pos + sep.size();
        }
        return arry->size();
    }
    // 读取文件的所有内容，将读取的内容放到一个Buffer中
    static bool ReadFile(const std::string &filename, std::string *buf)
    {
        std::ifstream ifs(filename, std::ios::binary);
        if (ifs.is_open() == false)
        {
            printf("OPEN %s FILE FAILED!!", filename.c_str());
            return false;
        }
        size_t fsize = 0;
        ifs.seekg(0, ifs.end); // 跳转读写位置到末尾
        fsize = ifs.tellg();   // 获取当前读写位置相对于起始位置的偏移量，从末尾偏移刚好就是文件大小
        ifs.seekg(0, ifs.beg); // 跳转到起始位置
        buf->resize(fsize);    // 开辟文件大小的空间
        ifs.read(&(*buf)[0], fsize);
        if (ifs.good() == false)
        {
            printf("READ %s FILE FAILED!!", filename.c_str());
            ifs.close();
            return false;
        }
        ifs.close();
        return true;
    }
    // 向文件写入数据
    static bool WriteFile(const std::string &filename, const std::string &buf)
    {
        std::ofstream ofs(filename, std::ios::binary | std::ios::trunc);
        if (ofs.is_open() == false)
        {
            printf("OPEN %s FILE FAILED!!", filename.c_str());
            return false;
        }
        ofs.write(buf.c_str(), buf.size());
        if (ofs.good() == false)
        {
            ERR_LOG("WRITE %s FILE FAILED!", filename.c_str());
            ofs.close();
            return false;
        }
        ofs.close();
        return true;
    }
    // URL编码，避免URL中资源路径与查询字符串中的特殊字符与HTTP请求中特殊字符产生歧义
    // 编码格式：将特殊字符的ascii值，转换为两个16进制字符，前缀%   C++ -> C%2B%2B
    //   不编码的特殊字符： RFC3986文档规定 . - _ ~ 字母，数字属于绝对不编码字符
    // RFC3986文档规定，编码格式 %HH
    // W3C标准中规定，查询字符串中的空格，需要编码为+， 解码则是+转空格
    static std::string UrlEncode(const std::string url, bool convert_space_to_plus)
    {
        std::string res;
        for (auto &c : url)
        {
            if (c == '.' || c == '-' || c == '_' || c == '~' || isalnum(c))
            {
                res += c;
                continue;
            }
            if (c == ' ' && convert_space_to_plus == true)
            {
                res += '+';
                continue;
            }
            // 剩下的字符都是需要编码成为 %HH 格式
            char tmp[4] = {0};
            // snprintf 与 printf比较类似，都是格式化字符串，只不过一个是打印，一个是放到一块空间中
            snprintf(tmp, 4, "%%%02X", c);
            res += tmp;
        }
        return res;
    }
    static char HEXTOI(char c)
    {
        if (c >= '0' && c <= '9')
        {
            return c - '0';
        }
        else if (c >= 'a' && c <= 'z')
        {
            return c - 'a' + 10;
        }
        else if (c >= 'A' && c <= 'Z')
        {
            return c - 'A' + 10;
        }
        return -1;
    }
    static std::string UrlDecode(const std::string url, bool convert_plus_to_space)
    {
        // 遇到了%，则将紧随其后的2个字符，转换为数字，第一个数字左移4位，然后加上第二个数字  + -> 2b  %2b->2 << 4 + 11
        std::string res;
        for (int i = 0; i < url.size(); i++)
        {
            if (url[i] == '+' && convert_plus_to_space == true)
            {
                res += ' ';
                continue;
            }
            if (url[i] == '%' && (i + 2) < url.size())
            {
                char v1 = HEXTOI(url[i + 1]);
                char v2 = HEXTOI(url[i + 2]);
                char v = v1 * 16 + v2;
                res += v;
                i += 2;
                continue;
            }
            res += url[i];
        }
        return res;
    }
    // 响应状态码的描述信息获取
    static std::string StatuDesc(int statu)
    {

        auto it = _statu_msg.find(statu);
        if (it != _statu_msg.end())
        {
            return it->second;
        }
        return "Unknow";
    }
    // 根据文件后缀名获取文件mime
    static std::string ExtMime(const std::string &filename)
    {

        // a.b.txt  先获取文件扩展名
        size_t pos = filename.find_last_of('.');
        if (pos == std::string::npos)
        {
            return "application/octet-stream";
        }
        // 根据扩展名，获取mime
        std::string ext = filename.substr(pos);
        auto it = _mime_msg.find(ext);
        if (it == _mime_msg.end())
        {
            return "application/octet-stream";
        }
        return it->second;
    }
    // 判断一个文件是否是一个目录
    static bool IsDirectory(const std::string &filename)
    {
        struct stat st;
        int ret = stat(filename.c_str(), &st);
        if (ret < 0)
        {
            return false;
        }
        return S_ISDIR(st.st_mode);
    }
    // 判断一个文件是否是一个普通文件
    static bool IsRegular(const std::string &filename)
    {
        struct stat st;
        int ret = stat(filename.c_str(), &st);
        if (ret < 0)
        {
            return false;
        }
        return S_ISREG(st.st_mode);
    }
    // 获取文件大小
    static uint64_t FileSize(const std::string &filename)
    {
        struct stat st;
        int ret = stat(filename.c_str(), &st);
        if (ret < 0)
        {
            return 0;
        }
        return st.st_size;
    }
    // http请求的资源路径有效性判断
    //  /index.html  --- 前边的/叫做相对根目录  映射的是某个服务器上的子目录
    //  想表达的意思就是，客户端只能请求相对根目录中的资源，其他地方的资源都不予理会
    //  /../login, 这个路径中的..会让路径的查找跑到相对根目录之外，这是不合理的，不安全的
    static bool ValidPath(const std::string &path)
    {
        // 思想：按照/进行路径分割，根据有多少子目录，计算目录深度，有多少层，深度不能小于0
        std::vector<std::string> subdir;
        Split(path, "/", &subdir);
        int level = 0;
        for (auto &dir : subdir)
        {
            if (dir == "..")
            {
                level--; // 任意一层走出相对根目录，就认为有问题
                if (level < 0)
                    return false;
                continue;
            }
            level++;
        }
        return true;
    }
    // 获取文件 stat 信息
    static bool GetFileStat(const std::string &filename, struct stat *st)
    {
        return stat(filename.c_str(), st) == 0;
    }
    // 生成 ETag：基于 inode、mtime 和 size（类 Nginx 格式）
    static std::string GetFileEtag(const struct stat &st)
    {
        std::stringstream ss;
        ss << std::hex << st.st_ino << "-" << st.st_mtime << "-" << st.st_size;
        return "\"" + ss.str() + "\"";
    }
    // 获取 Last-Modified 时间（RFC 1123 格式）
    static std::string GetFileLastModified(const struct stat &st)
    {
        char buf[80];
        struct tm tm;
        gmtime_r(&st.st_mtime, &tm);
        strftime(buf, sizeof(buf), "%a, %d %b %Y %H:%M:%S GMT", &tm);
        return std::string(buf);
    }
};

class HttpRequest
{
public:
    std::string _method;                                   // 请求方法
    std::string _path;                                     // 资源路径
    std::string _version;                                  // 协议版本
    std::string _body;                                     // 请求正文
    std::smatch _matches;                                  // 资源路径的正则提取数据
    std::unordered_map<std::string, std::string> _headers; // 头部字段
    std::unordered_map<std::string, std::string> _params;  // 查询字符串
    std::vector<std::pair<uint64_t, uint64_t>> _ranges;    // Range 请求范围
public:
    HttpRequest() : _version("HTTP/1.1") {}
    void ReSet()
    {
        _method.clear();
        _path.clear();
        _version = "HTTP/1.1";
        _body.clear();
        std::smatch match;
        _matches.swap(match);
        _headers.clear();
        _params.clear();
        _ranges.clear();
    }
    // 插入头部字段
    void SetHeader(const std::string &key, const std::string &val)
    {
        _headers.insert(std::make_pair(key, val));
    }
    // 判断是否存在指定头部字段
    bool HasHeader(const std::string &key) const
    {
        auto it = _headers.find(key);
        if (it == _headers.end())
        {
            return false;
        }
        return true;
    }
    // 获取指定头部字段的值
    std::string GetHeader(const std::string &key) const
    {
        auto it = _headers.find(key);
        if (it == _headers.end())
        {
            return "";
        }
        return it->second;
    }
    // 插入查询字符串
    void SetParam(const std::string &key, const std::string &val)
    {
        _params.insert(std::make_pair(key, val));
    }
    // 判断是否有某个指定的查询字符串
    bool HasParam(const std::string &key) const
    {
        auto it = _params.find(key);
        if (it == _params.end())
        {
            return false;
        }
        return true;
    }
    // 获取指定的查询字符串
    std::string GetParam(const std::string &key) const
    {
        auto it = _params.find(key);
        if (it == _params.end())
        {
            return "";
        }
        return it->second;
    }
    // 获取正文长度
    size_t ContentLength() const
    {
        // Content-Length: 1234\r\n
        bool ret = HasHeader("Content-Length");
        if (ret == false)
        {
            return 0;
        }
        std::string clen = GetHeader("Content-Length");
        return std::stol(clen);
    }
    // 判断是否是短链接
    bool Close() const
    {
        // HTTP/1.1 默认长连接，HTTP/1.0 默认短连接
        bool is_http11 = (_version == "HTTP/1.1");
        if (HasHeader("Connection") == true)
        {
            std::string conn = GetHeader("Connection");
            if (conn == "keep-alive")
                return false;
            if (conn == "close")
                return true;
        }
        // 没有 Connection 头时：HTTP/1.1 默认 keep-alive，HTTP/1.0 默认 close
        return !is_http11;
    }
    // 判断是否有 Range 请求
    bool HasRange() const { return !_ranges.empty(); }
    // 获取 Range 列表
    const std::vector<std::pair<uint64_t, uint64_t>> &GetRanges() const { return _ranges; }
    // 解析 Range 请求头: "bytes=start-end"，成功返回 true，失败返回 false（调用方应返回 416）
    bool ParseRangeHeader(uint64_t file_size)
    {
        if (!HasHeader("Range"))
            return false;
        std::string range_val = GetHeader("Range");
        if (range_val.size() <= 6 || range_val.find("bytes=") != 0)
            return false;
        std::string range_str = range_val.substr(6);
        // 不支持多范围
        if (range_str.find(',') != std::string::npos)
            return false;
        size_t dash_pos = range_str.find('-');
        if (dash_pos == std::string::npos)
            return false;
        try
        {
            std::string start_str = range_str.substr(0, dash_pos);
            std::string end_str = range_str.substr(dash_pos + 1);
            uint64_t start, end;
            if (start_str.empty())
            {
                // 格式: "-500" 表示最后500字节
                long suffix = std::stol(end_str);
                if (suffix <= 0)
                    return false;
                // 如果请求的后缀 ≥ 文件大小，直接从开头下载
                if ((uint64_t)suffix >= file_size)
                {
                    start = 0;
                }
                // 否则直接下载最后一部分
                else
                {
                    start = file_size - suffix;
                }
                end = file_size - 1;
            }
            else
            {

                start = std::stoul(start_str);
                if (end_str.empty())
                {
                    // 格式: "9500-" 表示从9500到末尾
                    end = file_size - 1;
                }
                else
                {
                    end = std::stoul(end_str);
                }
            }
            if (start > end || start >= file_size)
                return false;
            if (end >= file_size)
                end = file_size - 1;
            _ranges.clear();
            _ranges.push_back({start, end});
            return true;
        }
        catch (...)
        {
            return false;
        }
    }
};

class HttpResponse
{
public:
    int _statu;
    bool _redirect_flag;
    std::string _body;
    std::string _redirect_url;
    bool _use_sendfile;         // 是否使用 sendfile 发送
    std::string _sendfile_path; // sendfile 的文件路径
    uint64_t _sendfile_offset;  // sendfile 的文件偏移
    uint64_t _sendfile_size;    // sendfile 的文件大小
    std::string _version;
    std::unordered_map<std::string, std::string> _headers;

public:
    HttpResponse() : _version("HTTP/1.1"), _redirect_flag(false), _statu(200), _use_sendfile(false), _sendfile_offset(0), _sendfile_size(0) {}
    HttpResponse(int statu) : _version("HTTP/1.1"), _redirect_flag(false), _statu(statu), _use_sendfile(false), _sendfile_offset(0), _sendfile_size(0) {}
    void ReSet()
    {
        _statu = 200;
        _redirect_flag = false;
        _body.clear();
        _redirect_url.clear();
        _use_sendfile = false;
        _sendfile_path.clear();
        _sendfile_offset = 0;
        _sendfile_size = 0;
        _headers.clear();
        _version = "HTTP/1.1";
    }
    // 插入头部字段
    void SetHeader(const std::string &key, const std::string &val)
    {
        _headers.insert(std::make_pair(key, val));
    }
    // 判断是否存在指定头部字段
    bool HasHeader(const std::string &key)
    {
        auto it = _headers.find(key);
        if (it == _headers.end())
        {
            return false;
        }
        return true;
    }
    // 获取指定头部字段的值
    std::string GetHeader(const std::string &key)
    {
        auto it = _headers.find(key);
        if (it == _headers.end())
        {
            return "";
        }
        return it->second;
    }
    void SetContent(const std::string &body, const std::string &type = "text/html")
    {
        _body = body;
        SetHeader("Content-Type", type);
    }
    void SetRedirect(const std::string &url, int statu = 302)
    {
        _statu = statu;
        _redirect_flag = true;
        _redirect_url = url;
    }
    // 判断是否是短链接
    bool Close()
    {
        // HTTP/1.1 默认长连接，HTTP/1.0 默认短连接
        bool is_http11 = (_version == "HTTP/1.1");
        if (HasHeader("Connection") == true)
        {
            std::string conn = GetHeader("Connection");
            if (conn == "keep-alive")
                return false;
            if (conn == "close")
                return true;
        }
        // 没有 Connection 头时：HTTP/1.1 默认 keep-alive，HTTP/1.0 默认 close
        return !is_http11;
    }
};

typedef enum
{
    RECV_HTTP_ERROR,
    RECV_HTTP_LINE,
    RECV_HTTP_HEAD,
    RECV_HTTP_BODY,
    RECV_HTTP_OVER
} HttpRecvStatu;

#define MAX_LINE 8192
class HttpContext
{
private:
    int _resp_statu;           // 响应状态码
    HttpRecvStatu _recv_statu; // 当前接收及解析的阶段状态
    HttpRequest _request;      // 已经解析得到的请求信息
    uint64_t _max_body_size;   // 请求体最大大小限制，0表示不限制
private:
    bool ParseHttpLine(const std::string &line)
    {
        std::smatch matches;
        std::regex e("(GET|HEAD|POST|PUT|DELETE) ([^?]*)(?:\\?(.*))? (HTTP/1\\.[01])(?:\n|\r\n)?", std::regex::icase);
        bool ret = std::regex_match(line, matches, e);
        if (ret == false)
        {
            _recv_statu = RECV_HTTP_ERROR;
            _resp_statu = 400; // BAD REQUEST
            return false;
        }
        // 0 : GET /bitejiuyeke/login?user=xiaoming&pass=123123 HTTP/1.1
        // 1 : GET
        // 2 : /bitejiuyeke/login
        // 3 : user=xiaoming&pass=123123
        // 4 : HTTP/1.1
        // 请求方法的获取
        _request._method = matches[1];
        std::transform(_request._method.begin(), _request._method.end(), _request._method.begin(), ::toupper);
        // 资源路径的获取，需要进行URL解码操作，但是不需要+转空格
        _request._path = Util::UrlDecode(matches[2], false);
        // 协议版本的获取
        _request._version = matches[4];
        // 查询字符串的获取与处理
        std::vector<std::string> query_string_arry;
        std::string query_string = matches[3];
        // 查询字符串的格式 key=val&key=val....., 先以 & 符号进行分割，得到各个字串
        Util::Split(query_string, "&", &query_string_arry);
        // 针对各个字串，以 = 符号进行分割，得到key 和val， 得到之后也需要进行URL解码
        for (auto &str : query_string_arry)
        {
            size_t pos = str.find("=");
            if (pos == std::string::npos)
            {
                _recv_statu = RECV_HTTP_ERROR;
                _resp_statu = 400; // BAD REQUEST
                return false;
            }
            std::string key = Util::UrlDecode(str.substr(0, pos), true);
            std::string val = Util::UrlDecode(str.substr(pos + 1), true);
            _request.SetParam(key, val);
        }
        return true;
    }
    bool RecvHttpLine(Buffer *buf)
    {
        if (_recv_statu != RECV_HTTP_LINE)
            return false;
        // 1. 获取一行数据，带有末尾的换行
        std::string line = buf->GetLineAndPop();
        // 2. 需要考虑的一些要素：缓冲区中的数据不足一行， 获取的一行数据超大
        if (line.size() == 0)
        {
            // 缓冲区中的数据不足一行，则需要判断缓冲区的可读数据长度，如果很长了都不足一行，这是有问题的
            if (buf->ReadAbleSize() > MAX_LINE)
            {
                _recv_statu = RECV_HTTP_ERROR;
                _resp_statu = 414; // URI TOO LONG
                return false;
            }
            // 缓冲区中数据不足一行，但是也不多，就等等新数据的到来
            return true;
        }
        if (line.size() > MAX_LINE)
        {
            _recv_statu = RECV_HTTP_ERROR;
            _resp_statu = 414; // URI TOO LONG
            return false;
        }
        bool ret = ParseHttpLine(line);
        if (ret == false)
        {
            return false;
        }
        // 首行处理完毕，进入头部获取阶段
        _recv_statu = RECV_HTTP_HEAD;
        return true;
    }
    bool RecvHttpHead(Buffer *buf)
    {
        if (_recv_statu != RECV_HTTP_HEAD)
            return false;
        // 一行一行取出数据，直到遇到空行为止， 头部的格式 key: val\r\nkey: val\r\n....
        while (1)
        {
            std::string line = buf->GetLineAndPop();
            // 2. 需要考虑的一些要素：缓冲区中的数据不足一行， 获取的一行数据超大
            if (line.size() == 0)
            {
                // 缓冲区中的数据不足一行，则需要判断缓冲区的可读数据长度，如果很长了都不足一行，这是有问题的
                if (buf->ReadAbleSize() > MAX_LINE)
                {
                    _recv_statu = RECV_HTTP_ERROR;
                    _resp_statu = 414; // URI TOO LONG
                    return false;
                }
                // 缓冲区中数据不足一行，但是也不多，就等等新数据的到来
                return true;
            }
            if (line.size() > MAX_LINE)
            {
                _recv_statu = RECV_HTTP_ERROR;
                _resp_statu = 414; // URI TOO LONG
                return false;
            }
            if (line == "\n" || line == "\r\n")
            {
                break;
            }
            bool ret = ParseHttpHead(line);
            if (ret == false)
            {
                return false;
            }
        }
        // 头部处理完毕，进入正文获取阶段
        _recv_statu = RECV_HTTP_BODY;
        return true;
    }
    bool ParseHttpHead(std::string &line)
    {
        // key: val\r\nkey: val\r\n....
        if (line.back() == '\n')
            line.pop_back(); // 末尾是换行则去掉换行字符
        if (line.back() == '\r')
            line.pop_back(); // 末尾是回车则去掉回车字符
        size_t pos = line.find(": ");
        if (pos == std::string::npos)
        {
            _recv_statu = RECV_HTTP_ERROR;
            _resp_statu = 400; //
            return false;
        }
        std::string key = line.substr(0, pos);
        std::string val = line.substr(pos + 2);
        _request.SetHeader(key, val);
        return true;
    }
    bool RecvHttpBody(Buffer *buf)
    {
        if (_recv_statu != RECV_HTTP_BODY)
            return false;
        // 1. 获取正文长度
        size_t content_length = _request.ContentLength();
        if (content_length == 0)
        {
            // 没有正文，则请求接收解析完毕
            _recv_statu = RECV_HTTP_OVER;
            return true;
        }
        // 1.5 检查请求体是否超过大小限制
        if (_max_body_size > 0 && content_length > _max_body_size)
        {
            _recv_statu = RECV_HTTP_ERROR;
            _resp_statu = 413; // Payload Too Large
            return false;
        }
        // 2. 当前已经接收了多少正文,其实就是往  _request._body 中放了多少数据了
        size_t real_len = content_length - _request._body.size(); // 实际还需要接收的正文长度
        // 3. 接收正文放到body中，但是也要考虑当前缓冲区中的数据，是否是全部的正文
        //   3.1 缓冲区中数据，包含了当前请求的所有正文，则取出所需的数据
        if (buf->ReadAbleSize() >= real_len)
        {
            _request._body.append(buf->ReadPosition(), real_len);
            buf->MoveReadOffset(real_len);
            _recv_statu = RECV_HTTP_OVER;
            return true;
        }
        //  3.2 缓冲区中数据，无法满足当前正文的需要，数据不足，取出数据，然后等待新数据到来
        //   但在追加前检查是否已有数据加上即将读取的数据会超过限制
        if (_max_body_size > 0 && _request._body.size() + buf->ReadAbleSize() > _max_body_size)
        {
            _recv_statu = RECV_HTTP_ERROR;
            _resp_statu = 413; // Payload Too Large
            return false;
        }
        _request._body.append(buf->ReadPosition(), buf->ReadAbleSize());
        buf->MoveReadOffset(buf->ReadAbleSize());
        return true;
    }

public:
    HttpContext() : _resp_statu(200), _recv_statu(RECV_HTTP_LINE), _max_body_size(0) {}
    void ReSet()
    {
        _resp_statu = 200;
        _recv_statu = RECV_HTTP_LINE;
        _request.ReSet();
    }
    int RespStatu() { return _resp_statu; }
    HttpRecvStatu RecvStatu() { return _recv_statu; }
    HttpRequest &Request() { return _request; }
    void SetMaxBodySize(uint64_t size) { _max_body_size = size; }
    // 接收并解析HTTP请求
    void RecvHttpRequest(Buffer *buf)
    {
        // 不同的状态，做不同的事情，但是这里不要break， 因为处理完请求行后，应该立即处理头部，而不是退出等新数据
        switch (_recv_statu)
        {
        case RECV_HTTP_LINE:
            RecvHttpLine(buf);
        case RECV_HTTP_HEAD:
            RecvHttpHead(buf);
        case RECV_HTTP_BODY:
            RecvHttpBody(buf);
        }
        return;
    }
};

// ==================== 线程池类（异步执行业务处理） ====================
class ThreadPool
{
public:
    using Task = std::function<void()>;
    explicit ThreadPool(int num_threads) : _stop(false)
    {
        for (int i = 0; i < num_threads; ++i)
        {
            _threads.emplace_back([this]()
                                  {
                while (true) {
                    Task task;
                    {
                        std::unique_lock<std::mutex> lock(_mutex);
                        _cond.wait(lock, [this]() {
                            return _stop || !_tasks.empty();
                        });
                        if (_stop && _tasks.empty()) return;
                        task = std::move(_tasks.front());
                        _tasks.pop();
                    }
                    task();
                } });
        }
    }
    ~ThreadPool()
    {
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _stop = true;
        }
        _cond.notify_all();
        for (auto &t : _threads)
        {
            if (t.joinable())
                t.join();
        }
    }
    void Submit(Task task)
    {
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _tasks.push(std::move(task));
        }
        _cond.notify_one();
    }

private:
    std::vector<std::thread> _threads;
    std::queue<Task> _tasks;
    std::mutex _mutex;
    std::condition_variable _cond;
    std::atomic<bool> _stop;
};

class HttpServer
{
private:
    using Handler = std::function<void(const HttpRequest &, HttpResponse *)>;
    struct RouteEntry
    {
        std::regex pattern;
        Handler handler;
        int pool_id; // -1 表示同步（在 EventLoop 线程执行），>=0 表示异步线程池ID
    };
    using Handlers = std::vector<RouteEntry>;
    Handlers _get_route;
    Handlers _post_route;
    Handlers _put_route;
    Handlers _delete_route;
    std::string _basedir; // 静态资源根目录
    std::unique_ptr<TcpServer> _server;
    uint64_t _max_body_size;                  // 请求体大小限制，0不限制
    bool _enable_gzip;                        // 是否启用 Gzip 压缩
    size_t _gzip_threshold;                   // Gzip 最小压缩大小（字节）
    bool _enable_sendfile;                    // 是否启用 sendfile 零拷贝
    uint32_t _keepalive_timeout;              // 保活超时秒数，0=禁用
    std::unique_ptr<TcpServer> _https_server; // HTTPS服务器实例
    std::thread _https_thread;                // HTTPS服务器线程

    // 异步处理相关
    std::unordered_map<int, std::unique_ptr<ThreadPool>> _thread_pools; // 线程池集合
    std::atomic<size_t> _async_discarded{0};                            // 因连接断开而丢弃的异步响应计数

private:
    void ErrorHandler(const HttpRequest &req, HttpResponse *rsp)
    {
        // 1. 组织一个错误展示页面
        std::string body;
        body += "<html>";
        body += "<head>";
        body += "<meta http-equiv='Content-Type' content='text/html;charset=utf-8'>";
        body += "</head>";
        body += "<body>";
        body += "<h1>";
        body += std::to_string(rsp->_statu);
        body += " ";
        body += Util::StatuDesc(rsp->_statu);
        body += "</h1>";
        body += "</body>";
        body += "</html>";
        // 2. 将页面数据，当作响应正文，放入rsp中
        rsp->SetContent(body, "text/html");
    }
    // 将HttpResponse中的要素按照http协议格式进行组织，发送
    void WriteReponse(const PtrConnection &conn, const HttpRequest &req, HttpResponse &rsp)
    {
        // 0. 传递请求的 HTTP 版本，用于判断默认 keep-alive
        rsp._version = req._version;

        // 1. 先完善头部字段
        if (req.Close() == true)
        {
            rsp.SetHeader("Connection", "close");
        }
        else
        {
            rsp.SetHeader("Connection", "keep-alive");
            if (_keepalive_timeout > 0)
            {
                rsp.SetHeader("Keep-Alive", "timeout=" + std::to_string(_keepalive_timeout));
            }
        }
        if (rsp._redirect_flag == true)
        {
            rsp.SetHeader("Location", rsp._redirect_url);
        }
        // 2. 304 Not Modified：无 body 响应
        if (rsp._statu == 304)
        {
            rsp._body.clear();
            rsp._use_sendfile = false;
            std::stringstream rsp_str;
            rsp_str << req._version << " 304 Not Modified\r\n";
            for (auto &head : rsp._headers)
            {
                rsp_str << head.first << ": " << head.second << "\r\n";
            }
            rsp_str << "\r\n";
            conn->Send(rsp_str.str().c_str(), rsp_str.str().size());
            return;
        }
        // 3. 如果使用 sendfile 零拷贝发送
        if (rsp._use_sendfile)
        {
            // 构建响应头（不含 body）
            std::stringstream rsp_str;
            rsp_str << req._version << " " << rsp._statu << " " << Util::StatuDesc(rsp._statu) << "\r\n";
            for (auto &head : rsp._headers)
            {
                rsp_str << head.first << ": " << head.second << "\r\n";
            }
            rsp_str << "\r\n";
            // 打开文件
            int filefd = open(rsp._sendfile_path.c_str(), O_RDONLY);
            if (filefd < 0)
            {
                // 文件打开失败，回退到错误处理
                rsp._use_sendfile = false;
                rsp._body.clear();
                rsp._statu = 404;
                ErrorHandler(req, &rsp);
                // 继续走普通发送路径
            }
            else
            {
                conn->SendFile(rsp_str.str(), filefd, rsp._sendfile_offset, rsp._sendfile_size);
                return;
            }
        }
        // 3. 补充 body 相关头部
        if (rsp._body.empty() == false && rsp.HasHeader("Content-Length") == false)
        {
            rsp.SetHeader("Content-Length", std::to_string(rsp._body.size()));
        }
        if (rsp._body.empty() == false && rsp.HasHeader("Content-Type") == false)
        {
            rsp.SetHeader("Content-Type", "application/octet-stream");
        }
        // 4. Gzip 压缩：如果启用了压缩，请求方接受 gzip，且 body 适合压缩
        if (_enable_gzip && rsp._body.empty() == false &&
            rsp._body.size() >= _gzip_threshold &&
            req.HasHeader("Accept-Encoding") &&
            req.GetHeader("Accept-Encoding").find("gzip") != std::string::npos &&
            GzipCompressor::IsCompressible(rsp.GetHeader("Content-Type")))
        {
            std::string compressed;
            if (GzipCompressor::Compress(rsp._body, compressed))
            {
                rsp._body.swap(compressed);
                rsp.SetHeader("Content-Encoding", "gzip");
                rsp.SetHeader("Content-Length", std::to_string(rsp._body.size()));
            }
        }
        // 5. 将rsp中的要素，按照http协议格式进行组织
        std::stringstream rsp_str;
        rsp_str << req._version << " " << rsp._statu << " " << Util::StatuDesc(rsp._statu) << "\r\n";
        for (auto &head : rsp._headers)
        {
            rsp_str << head.first << ": " << head.second << "\r\n";
        }
        rsp_str << "\r\n";
        rsp_str << rsp._body;
        // 6. 发送数据
        conn->Send(rsp_str.str().c_str(), rsp_str.str().size());
    }
    bool IsFileHandler(const HttpRequest &req)
    {
        // 1. 必须设置了静态资源根目录
        if (_basedir.empty())
        {
            return false;
        }
        // 2. 请求方法，必须是GET / HEAD请求方法
        if (req._method != "GET" && req._method != "HEAD")
        {
            return false;
        }
        // 3. 请求的资源路径必须是一个合法路径
        if (Util::ValidPath(req._path) == false)
        {
            return false;
        }
        // 4. 请求的资源必须存在,且是一个普通文件
        //    有一种请求比较特殊 -- 目录：/, /image/， 这种情况给后边默认追加一个 index.html
        // index.html    /image/a.png
        // 不要忘了前缀的相对根目录,也就是将请求路径转换为实际存在的路径  /image/a.png  ->   ./wwwroot/image/a.png
        std::string req_path = _basedir + req._path; // 为了避免直接修改请求的资源路径，因此定义一个临时对象
        if (req._path.back() == '/')
        {
            req_path += "index.html";
        }
        if (Util::IsRegular(req_path) == false)
        {
            return false;
        }
        return true;
    }
    // 静态资源的请求处理 --- 将静态资源文件的数据读取出来，放到rsp的_body中, 并设置mime
    void FileHandler(const HttpRequest &req, HttpResponse *rsp)
    {
        std::string req_path = _basedir + req._path;
        if (req._path.back() == '/')
        {
            req_path += "index.html";
        }
        // 获取文件信息
        struct stat st;
        if (!Util::GetFileStat(req_path, &st) || st.st_size == 0)
        {
            return; // 文件不存在或为空
        }
        uint64_t file_size = st.st_size;
        std::string mime = Util::ExtMime(req_path);
        std::string etag = Util::GetFileEtag(st);
        std::string last_modified = Util::GetFileLastModified(st);

        // 检查 If-None-Match（强校验器，优先于 If-Modified-Since）
        if (req.HasHeader("If-None-Match") && req.GetHeader("If-None-Match") == etag)
        {
            rsp->_statu = 304;
            rsp->SetHeader("ETag", etag);
            return;
        }
        // 检查 If-Modified-Since（弱校验器）
        if (req.HasHeader("If-Modified-Since") && req.GetHeader("If-Modified-Since") == last_modified)
        {
            rsp->_statu = 304;
            rsp->SetHeader("Last-Modified", last_modified);
            return;
        }

        rsp->SetHeader("Content-Type", mime);
        rsp->SetHeader("ETag", etag);
        rsp->SetHeader("Last-Modified", last_modified);
        // 处理 Range 请求
        uint64_t range_start = 0;
        uint64_t range_end = file_size - 1;
        bool has_range = false;
        if (req.HasHeader("Range"))
        {
            HttpRequest &mutable_req = const_cast<HttpRequest &>(req);
            if (mutable_req.ParseRangeHeader(file_size))
            {
                has_range = true;
                range_start = mutable_req.GetRanges()[0].first;
                range_end = mutable_req.GetRanges()[0].second;
                rsp->_statu = 206;
                rsp->SetHeader("Content-Range",
                               "bytes " + std::to_string(range_start) + "-" +
                                   std::to_string(range_end) + "/" + std::to_string(file_size));
            }
            else
            {
                rsp->_statu = 416;
                return;
            }
        }
        uint64_t content_length = (has_range ? range_end - range_start + 1 : file_size);
        rsp->SetHeader("Content-Length", std::to_string(content_length));
        // 如果启用了 sendfile，设置 sendfile 信息
        // 但如果 gzip 也启用，且客户端接受 gzip 且内容可压缩，则回退到普通模式
        if (_enable_sendfile)
        {
            bool use_sendfile = true;
            if (_enable_gzip && GzipCompressor::IsCompressible(mime))
            {
                if (req.HasHeader("Accept-Encoding") &&
                    req.GetHeader("Accept-Encoding").find("gzip") != std::string::npos)
                {
                    use_sendfile = false;
                }
            }
            if (use_sendfile)
            {
                rsp->_use_sendfile = true;
                rsp->_sendfile_path = req_path;
                rsp->_sendfile_offset = range_start;
                rsp->_sendfile_size = content_length;
                return;
            }
        }
        // 非 sendfile 模式：读取文件内容
        if (has_range)
        {
            std::string full_body;
            if (Util::ReadFile(req_path, &full_body) == false)
            {
                return;
            }
            rsp->_body = full_body.substr(range_start, content_length);
        }
        else
        {
            Util::ReadFile(req_path, &rsp->_body);
        }
        return;
    }
    // 查找请求对应的路由条目，返回 handler 和 pool_id，不执行 handler
    // 返回值：true 找到路由，false 未找到
    bool FindRouteEntry(HttpRequest &req, Handler &handler, int &pool_id)
    {
        // 1. 先检查是否为静态资源请求（文件处理始终同步）
        if (IsFileHandler(req))
        {
            handler = [this](const HttpRequest &r, HttpResponse *rs)
            { FileHandler(r, rs); };
            pool_id = -1;
            return true;
        }
        // 2. 在对应请求方法的路由表中查找
        Handlers *handlers = nullptr;
        if (req._method == "GET" || req._method == "HEAD")
            handlers = &_get_route;
        else if (req._method == "POST")
            handlers = &_post_route;
        else if (req._method == "PUT")
            handlers = &_put_route;
        else if (req._method == "DELETE")
            handlers = &_delete_route;

        if (handlers)
        {
            for (auto &entry : *handlers)
            {
                if (std::regex_match(req._path, req._matches, entry.pattern))
                {
                    handler = entry.handler;
                    pool_id = entry.pool_id;
                    return true;
                }
            }
        }
        pool_id = -1;
        return false;
    }
    // 异步完成回调（在 EventLoop 线程中执行）
    void OnAsyncComplete(const std::weak_ptr<Connection> &weak_conn,
                         const HttpRequest &req, HttpResponse &rsp)
    {
        auto conn = weak_conn.lock();
        if (!conn)
        {
            _async_discarded++;
            return;
        }
        WriteReponse(conn, req, rsp);
        if (rsp.Close())
        {
            conn->Shutdown();
        }
        else
        {
            if (_keepalive_timeout > 0)
            {
                conn->SetKeepaliveTimer();
            }
            conn->ProcessBufferedData();
        }
    }
    // 设置上下文
    void OnConnected(const PtrConnection &conn)
    {
        HttpContext context;
        if (_max_body_size > 0)
        {
            context.SetMaxBodySize(_max_body_size);
        }
        conn->SetContext(context);
        if (_keepalive_timeout > 0)
        {
            conn->SetKeepAliveTimeout(_keepalive_timeout);
            conn->SetKeepaliveTimer(); // 连接建立即启动保活定时器，防止恶意客户端零碎报文绕过
        }
        DBG_LOG("NEW CONNECTION %p", conn.get());
    }
    // 缓冲区数据解析+处理（支持异步业务处理）
    void OnMessage(const PtrConnection &conn, Buffer *buffer)
    {

        while (buffer->ReadAbleSize() > 0)
        {
            // 1. 获取上下文
            HttpContext *context = conn->GetContext()->get<HttpContext>();
            // 2. 通过上下文对缓冲区数据进行解析，得到HttpRequest对象
            context->RecvHttpRequest(buffer);
            HttpRequest &req = context->Request();
            HttpResponse rsp(context->RespStatu());
            if (context->RespStatu() >= 400)
            {
                // 进行错误响应，关闭连接
                ErrorHandler(req, &rsp);      // 填充一个错误显示页面数据到rsp中
                WriteReponse(conn, req, rsp); // 组织响应发送给客户端
                context->ReSet();
                buffer->MoveReadOffset(buffer->ReadAbleSize()); // 出错了就把缓冲区数据清空
                conn->Shutdown();                               // 关闭连接
                return;
            }
            if (context->RecvStatu() != RECV_HTTP_OVER)
            {
                // 当前请求还没有接收完整,则退出，等新数据到来再重新继续处理
                return;
            }
            // 新请求到达，取消保活定时器，退化为非活跃超时
            if (_keepalive_timeout > 0)
            {
                conn->CancelKeepaliveTimer();
            }
            // 3. 查找路由，确定 handler 和 pool_id
            Handler handler;
            int pool_id = -1;
            bool found = FindRouteEntry(req, handler, pool_id);

            if (!found)
            {
                // 未找到路由，返回 404
                rsp._statu = 404;
                ErrorHandler(req, &rsp);
                WriteReponse(conn, req, rsp);
                context->ReSet();
                if (rsp.Close())
                    conn->Shutdown();
                else if (_keepalive_timeout > 0)
                    conn->SetKeepaliveTimer();
                continue;
            }

            if (pool_id < 0)
            {
                // ========== 同步路径（在 EventLoop 线程直接执行） ==========
                handler(req, &rsp);
                WriteReponse(conn, req, rsp);
                context->ReSet();
                if (rsp.Close())
                    conn->Shutdown();
                else if (_keepalive_timeout > 0)
                    conn->SetKeepaliveTimer();
                continue;
            }

            // ========== 异步路径（提交到线程池执行） ==========
            HttpRequest req_copy = req; // 拷贝请求（context->ReSet 后会清空原请求）
            context->ReSet();           // 重置上下文，以便后续请求复用

            auto weak_conn = std::weak_ptr<Connection>(conn);
            EventLoop *loop = conn->GetLoop();

            // 查找线程池
            auto pool_it = _thread_pools.find(pool_id);
            if (pool_it == _thread_pools.end())
            {
                ERR_LOG("Thread pool %d not found, fallback to sync", pool_id);
                handler(req_copy, &rsp);
                rsp._statu = 500;
                ErrorHandler(req_copy, &rsp);
                WriteReponse(conn, req_copy, rsp);
                if (rsp.Close())
                    conn->Shutdown();
                else if (_keepalive_timeout > 0)
                    conn->SetKeepaliveTimer();
                return;
            }

            // 提交到线程池
            pool_it->second->Submit(
                [this, handler, weak_conn, loop, req_copy, rsp]() mutable
                {
                    // 1. 在 Worker 线程中执行业务处理
                    handler(req_copy, &rsp);
                    // 2. 将结果投递回 EventLoop 线程（rsp 按值拷贝到 bind 中，避免引用悬空）
                    loop->RunInLoop(std::bind(&HttpServer::OnAsyncComplete, this,
                                              weak_conn, req_copy, rsp));
                });

            // 当前批次不再继续处理（剩余数据由 OnAsyncComplete 中的 ProcessBufferedData 触发）
            return;
        }
        return;
    }

public:
    HttpServer()
        : _max_body_size(0), _enable_gzip(false), _gzip_threshold(1024), _enable_sendfile(false),
          _keepalive_timeout(75)
    {}
    // 启用 HTTP 服务
    void EnableHttp(int port, int timeout = DEFALT_TIMEOUT)
    {
        _server.reset(new TcpServer(port));
        _server->EnableInactiveRelease(timeout);
        _server->SetConnectedCallback(std::bind(&HttpServer::OnConnected, this, std::placeholders::_1));
        _server->SetMessageCallback(std::bind(&HttpServer::OnMessage, this, std::placeholders::_1, std::placeholders::_2));
    }
    // 从配置对象启用 HTTP 服务
    void EnableHttp(const ServerConfig &config)
    {
        int port = config.GetInt("port", 8085);
        int timeout = config.GetInt("timeout", DEFALT_TIMEOUT);
        EnableHttp(port, timeout);

        int thread_count = config.GetInt("thread_count", 3);
        _server->SetThreadCount(thread_count);

        size_t max_conns = config.GetInt("max_connections", 10000);
        _server->SetMaxConnections(max_conns);

        _max_body_size = config.GetInt("max_body_size", 0);
        _enable_gzip = config.GetBool("enable_gzip", false);
        _enable_sendfile = config.GetBool("enable_sendfile", false);
        _keepalive_timeout = config.GetInt("keepalive_timeout", 75);

        // TCP keepalive
        if (config.GetBool("tcp_keepalive", false))
        {
            int idle = config.GetInt("tcp_keepidle", 60);
            int interval = config.GetInt("tcp_keepintvl", 10);
            int cnt = config.GetInt("tcp_keepcnt", 3);
            _server->EnableTcpKeepAlive(idle, interval, cnt);
        }

        std::string basedir = config.GetString("basedir", "./wwwroot/");
        if (!basedir.empty())
        {
            SetBaseDir(basedir);
        }
    }
    void SetBaseDir(const std::string &path)
    {
        assert(Util::IsDirectory(path) == true);
        _basedir = path;
    }
    /*设置/添加，请求（请求的正则表达）与处理函数的映射关系*/
    /* pool_id: -1（默认）表示同步执行，>=0 表示在对应线程池中异步执行 */
    void Get(const std::string &pattern, const Handler &handler, int pool_id = -1)
    {
        _get_route.push_back({std::regex(pattern), handler, pool_id});
    }
    void Post(const std::string &pattern, const Handler &handler, int pool_id = -1)
    {
        _post_route.push_back({std::regex(pattern), handler, pool_id});
    }
    void Put(const std::string &pattern, const Handler &handler, int pool_id = -1)
    {
        _put_route.push_back({std::regex(pattern), handler, pool_id});
    }
    void Delete(const std::string &pattern, const Handler &handler, int pool_id = -1)
    {
        _delete_route.push_back({std::regex(pattern), handler, pool_id});
    }
    void SetThreadCount(int count)
    {
        if (_server) _server->SetThreadCount(count);
    }
    // 设置请求体大小限制（字节），0表示不限制
    void SetMaxBodySize(uint64_t size) { _max_body_size = size; }
    // 设置 HTTP keep-alive 超时秒数（用于测试和运行时调整）
    void SetKeepAliveTimeout(uint32_t sec) { _keepalive_timeout = sec; }
    // 启用 Gzip 压缩
    void EnableGzip(bool on = true) { _enable_gzip = on; }
    // 设置 Gzip 压缩的最小 body 大小（字节）
    void SetGzipThreshold(size_t bytes) { _gzip_threshold = bytes; }
    // 启用 sendfile 零拷贝文件发送
    void EnableSendfile(bool on = true) { _enable_sendfile = on; }
    // 启用HTTPS支持
    void EnableHttps(int port, const std::string &cert_file, const std::string &key_file)
    {
        try
        {
            // 初始化SSL上下文
            SslContext::Instance()->Initialize(cert_file, key_file);

            // 创建HTTPS服务器
            _https_server.reset(new TcpServer(port));

            // 启用SSL支持
            _https_server->EnableSsl();

            // 设置与HTTP服务器相同的配置
            _https_server->EnableInactiveRelease(DEFALT_TIMEOUT);
            _https_server->SetConnectedCallback(std::bind(&HttpServer::OnConnected, this, std::placeholders::_1));
            _https_server->SetMessageCallback(std::bind(&HttpServer::OnMessage, this, std::placeholders::_1, std::placeholders::_2));

            DBG_LOG("HTTPS enabled on port %d", port);
        }
        catch (const SslException &e)
        {
            ERR_LOG("Failed to enable HTTPS: %s", e.what());
            throw;
        }
    }
    // 创建业务线程池
    // pool_id: 线程池编号（与路由注册时的 pool_id 对应）
    // num_threads: 线程数量
    void CreateThreadPool(int pool_id, int num_threads)
    {
        if (_thread_pools.find(pool_id) != _thread_pools.end())
        {
            DBG_LOG("Thread pool %d already exists, skip", pool_id);
            return;
        }
        _thread_pools[pool_id] = std::unique_ptr<ThreadPool>(new ThreadPool(num_threads));
        DBG_LOG("CREATE THREAD POOL %d WITH %d THREADS", pool_id, num_threads);
    }
    // 获取底层 EventLoop 指针（用于信号处理等）
    EventLoop *GetBaseLoop() {
        if (_server) return _server->GetBaseLoop();
        if (_https_server) return _https_server->GetBaseLoop();
        return nullptr;
    }
    // 优雅关闭服务器（停止所有线程池和 EventLoop）
    void Stop()
    {
        // 1. 先停止线程池，等待正在执行的任务完成
        //    （任务完成后投递的回调会进入 EventLoop 的任务队列）
        _thread_pools.clear();
        // 2. 再停止 TCP 服务器的所有 EventLoop
        if (_server) _server->Stop();
        if (_https_server) _https_server->Stop();
    }
    void Listen()
    {
        // 如果启用了HTTPS，在新线程中启动HTTPS服务器
        if (_https_server)
        {
            _https_thread = std::thread([](TcpServer *server)
                                        {
                try
                {
                    server->Start();
                }
                catch (const std::exception& e)
                {
                    ERR_LOG("HTTPS server thread exception: %s", e.what());
                } }, _https_server.get());

            // 分离线程，让它在后台运行
            _https_thread.detach();

            DBG_LOG("HTTPS server started on separate thread");
        }

        // 在主线程中启动HTTP服务器（阻塞）
        if (_server) _server->Start();
    }
};