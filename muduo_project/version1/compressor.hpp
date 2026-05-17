#ifndef __COMPRESSOR_HPP__
#define __COMPRESSOR_HPP__

#include <string>
#include <zlib.h>

class GzipCompressor {
public:
    // Gzip 压缩数据
    static bool Compress(const std::string& input, std::string& output) {
        if (input.empty()) return false;

        z_stream strm;
        memset(&strm, 0, sizeof(strm));
        // 使用 windowBits = 15 + 16 表示 gzip 格式
        if (deflateInit2(&strm, Z_DEFAULT_COMPRESSION, Z_DEFLATED,
                         15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK) {
            return false;
        }

        size_t bound = deflateBound(&strm, input.size());
        output.resize(bound);

        strm.next_in = (Bytef*)input.data();
        strm.avail_in = input.size();
        strm.next_out = (Bytef*)&output[0];
        strm.avail_out = output.size();

        int ret = deflate(&strm, Z_FINISH);
        if (ret != Z_STREAM_END) {
            deflateEnd(&strm);
            return false;
        }

        output.resize(strm.total_out);
        deflateEnd(&strm);
        return true;
    }

    // 检查 Content-Type 是否适合压缩（仅压缩文本类型）
    static bool IsCompressible(const std::string& content_type) {
        if (content_type.empty()) return true;
        // 仅压缩文本类 MIME
        if (content_type.find("text/") == 0) return true;
        if (content_type.find("application/javascript") != std::string::npos) return true;
        if (content_type.find("application/json") != std::string::npos) return true;
        if (content_type.find("application/xml") != std::string::npos) return true;
        if (content_type.find("application/xhtml") != std::string::npos) return true;
        if (content_type.find("image/svg+xml") != std::string::npos) return true;
        return false;
    }
};

#endif // __COMPRESSOR_HPP__
