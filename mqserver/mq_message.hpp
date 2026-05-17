#ifndef __M_MSG_H__
#define __M_MSG_H__
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <list>
#include <functional>
#include <dirent.h>
#include <algorithm>
#include <set>

namespace bitmq
{
#define MAX_SEGMENT_SIZE (64 * 1024 * 1024) // 64MB
#define WAL_ENTRY_INSERT 1
#define WAL_ENTRY_ACK 2

    using MessagePtr = std::shared_ptr<bitmq::Message>;

    // 段索引条目
    struct SegIndexEntry
    {
        int seg_id;        // 段文件编号
        uint32_t offset;   // 段文件中的偏移（指向uint32_t长度字段起始）
        uint32_t msg_len;  // protobuf数据长度
        bool deleted;      // 是否已确认删除
    };

    // ============ SegmentFileManager：分段文件 + WAL 存储引擎 ============
    class SegmentFileManager
    {
    public:
        using ptr = std::shared_ptr<SegmentFileManager>;

        SegmentFileManager(const std::string &basedir, const std::string &qname)
            : _basedir(basedir), _qname(qname),
              _current_seg_id(0), _current_seg_size(0), _valid_count(0), _total_count(0)
        {
            if (_basedir.back() != '/')
                _basedir.push_back('/');
            _seg_dir = _basedir + qname + "/";
            _wal_path = _seg_dir + "wal.log";
        }

        ~SegmentFileManager()
        {
            _wal_buf.close();
            _seg_buf.close();
        }

        // 初始化：创建队列目录
        bool init()
        {
            if (!FileHelper(_seg_dir).exists())
            {
                if (!FileHelper::createDirectory(_seg_dir))
                {
                    DLOG("创建目录 %s 失败", _seg_dir.c_str());
                    return false;
                }
            }
            return true;
        }

        // 插入消息：WAL → 段文件 → 索引
        bool insert(MessagePtr &msg)
        {
            std::string payload = msg->payload().SerializeAsString();
            uint32_t msglen = static_cast<uint32_t>(payload.size());

            // 1. 写WAL条目（INSERT）
            uint8_t wal_type = WAL_ENTRY_INSERT;
            std::string wal_body;
            wal_body.push_back(static_cast<char>(wal_type));
            wal_body.append(payload);

            uint32_t crc = crc32_wal(wal_body.data(), wal_body.size());
            uint32_t body_len = static_cast<uint32_t>(wal_body.size());

            ensureWalOpen();
            _wal_buf.append(reinterpret_cast<const char *>(&crc), 4);
            _wal_buf.append(reinterpret_cast<const char *>(&body_len), 4);
            _wal_buf.append(wal_body.data(), wal_body.size());

            // 2. 写段文件
            ensureSegOpen();
            uint32_t seg_offset = static_cast<uint32_t>(_current_seg_size);

            _seg_buf.append(reinterpret_cast<const char *>(&msglen), 4);
            _seg_buf.append(payload.data(), payload.size());

            _current_seg_size += (4 + msglen);

            // 3. 检查是否需要轮转段文件
            if (_current_seg_size >= MAX_SEGMENT_SIZE)
            {
                rotateSegment();
            }

            // 4. 更新索引
            std::string msg_id = msg->payload().properties().id();
            SegIndexEntry entry;
            entry.seg_id = _current_seg_id;
            entry.offset = seg_offset;
            entry.msg_len = msglen;
            entry.deleted = false;
            _index[msg_id] = entry;
            _valid_count++;
            _total_count++;

            // 更新Message元数据（偏移/长度指向段文件中的位置）
            msg->set_offset(seg_offset + 4);
            msg->set_length(msglen);

            return true;
        }

        // ACK消息：写WAL（ACK条目），标记索引已删除（不碰段文件）
        bool ack(const std::string &msg_id)
        {
            auto it = _index.find(msg_id);
            if (it == _index.end() || it->second.deleted)
            {
                return false;
            }

            // 写WAL条目（ACK）
            uint8_t wal_type = WAL_ENTRY_ACK;
            std::string wal_body;
            wal_body.push_back(static_cast<char>(wal_type));
            wal_body.append(msg_id);

            uint32_t crc = crc32_wal(wal_body.data(), wal_body.size());
            uint32_t body_len = static_cast<uint32_t>(wal_body.size());

            ensureWalOpen();
            _wal_buf.append(reinterpret_cast<const char *>(&crc), 4);
            _wal_buf.append(reinterpret_cast<const char *>(&body_len), 4);
            _wal_buf.append(wal_body.data(), wal_body.size());

            // 标记索引已删除
            it->second.deleted = true;
            _valid_count--;

            return true;
        }

        // 恢复：扫描段文件 → 回放WAL → 生成有效消息列表
        std::list<MessagePtr> recovery()
        {
            std::list<MessagePtr> msgs;

            init();

            // 1. 列出所有段文件
            std::vector<int> seg_ids;
            DIR *dir = opendir(_seg_dir.c_str());
            if (dir)
            {
                struct dirent *entry;
                while ((entry = readdir(dir)) != nullptr)
                {
                    std::string name(entry->d_name);
                    std::string prefix = _qname + ".seg.";
                    if (name.size() > prefix.size() &&
                        name.substr(0, prefix.size()) == prefix &&
                        name.find(".tmp") == std::string::npos)
                    {
                        int seg_id = std::stoi(name.substr(prefix.size()));
                        seg_ids.push_back(seg_id);
                    }
                }
                closedir(dir);
            }
            std::sort(seg_ids.begin(), seg_ids.end());

            // 2. 扫描每个段文件，构建索引
            for (int seg_id : seg_ids)
            {
                std::string seg_path = segmentPath(seg_id);
                FileHelper fh(seg_path);
                if (!fh.exists())
                    continue;

                size_t fsize = fh.size();
                size_t offset = 0;

                while (offset + 4 <= fsize)
                {
                    uint32_t msglen = 0;
                    if (!fh.read(reinterpret_cast<char *>(&msglen), offset, 4))
                        break;
                    offset += 4;

                    if (offset + msglen > fsize)
                        break;

                    std::string payload_data(msglen, '\0');
                    if (!fh.read(&payload_data[0], offset, msglen))
                        break;

                    bitmq::Message::Payload payload;
                    if (!payload.ParseFromString(payload_data))
                    {
                        offset += msglen;
                        continue;
                    }

                    std::string msg_id = payload.properties().id();

                    SegIndexEntry idx_entry;
                    idx_entry.seg_id = seg_id;
                    idx_entry.offset = static_cast<uint32_t>(offset - 4);
                    idx_entry.msg_len = msglen;
                    idx_entry.deleted = false;
                    _index[msg_id] = idx_entry;
                    _valid_count++;
                    _total_count++;

                    offset += msglen;
                }

                if (seg_id > _current_seg_id)
                {
                    _current_seg_id = seg_id;
                    _current_seg_size = fsize;
                }
            }

            // 设置当前段为最后一个段（下一个insert继续追加）
            if (seg_ids.empty())
            {
                _current_seg_id = 0;
                _current_seg_size = 0;
            }
            else
            {
                _current_seg_id = seg_ids.back();
                _current_seg_size = 0; // 打开时由ensureSegOpen获取实际大小
            }

            // 3. 回放WAL
            FileHelper wal_fh(_wal_path);
            if (wal_fh.exists())
            {
                size_t wsize = wal_fh.size();
                size_t woffset = 0;

                while (woffset + 8 <= wsize)
                {
                    uint32_t crc_read = 0;
                    uint32_t body_len = 0;

                    if (!wal_fh.read(reinterpret_cast<char *>(&crc_read), woffset, 4))
                        break;
                    if (!wal_fh.read(reinterpret_cast<char *>(&body_len), woffset + 4, 4))
                        break;
                    woffset += 8;

                    if (woffset + body_len > wsize)
                        break;

                    std::string wal_body(body_len, '\0');
                    if (!wal_fh.read(&wal_body[0], woffset, body_len))
                        break;

                    // 校验CRC
                    uint32_t crc_calc = crc32_wal(wal_body.data(), body_len);
                    if (crc_calc != crc_read)
                    {
                        woffset += body_len;
                        continue;
                    }

                    uint8_t type = static_cast<uint8_t>(wal_body[0]);
                    std::string content = wal_body.substr(1);

                    if (type == WAL_ENTRY_INSERT)
                    {
                        bitmq::Message::Payload payload;
                        if (!payload.ParseFromString(content))
                        {
                            woffset += body_len;
                            continue;
                        }

                        std::string msg_id = payload.properties().id();
                        if (_index.find(msg_id) == _index.end())
                        {
                            // WAL中有但段文件中没有，写入当前段
                            MessagePtr msg = std::make_shared<Message>();
                            *msg->mutable_payload() = payload;

                            std::string pdata = payload.SerializeAsString();
                            uint32_t len = static_cast<uint32_t>(pdata.size());

                            ensureSegOpen();
                            uint32_t seg_off = static_cast<uint32_t>(_current_seg_size);
                            _seg_buf.append(reinterpret_cast<const char *>(&len), 4);
                            _seg_buf.append(pdata.data(), len);
                            _seg_buf.flush();
                            _current_seg_size += (4 + len);

                            SegIndexEntry entry;
                            entry.seg_id = _current_seg_id;
                            entry.offset = seg_off;
                            entry.msg_len = len;
                            entry.deleted = false;
                            _index[msg_id] = entry;
                            _valid_count++;
                            _total_count++;

                            if (_current_seg_size >= MAX_SEGMENT_SIZE)
                            {
                                rotateSegment();
                            }
                        }
                    }
                    else if (type == WAL_ENTRY_ACK)
                    {
                        std::string ack_msg_id = content;
                        auto it = _index.find(ack_msg_id);
                        if (it != _index.end() && !it->second.deleted)
                        {
                            it->second.deleted = true;
                            _valid_count--;
                        }
                    }

                    woffset += body_len;
                }
            }

            // 4. 从段文件加载有效消息到内存
            for (auto &pair : _index)
            {
                if (pair.second.deleted)
                    continue;

                auto &entry = pair.second;
                std::string seg_path = segmentPath(entry.seg_id);

                FileHelper fh(seg_path);
                if (!fh.exists())
                    continue;

                uint32_t payload_offset = entry.offset + 4;
                std::string payload_data(entry.msg_len, '\0');
                if (!fh.read(&payload_data[0], payload_offset, entry.msg_len))
                {
                    DLOG("恢复：读取段 %d 偏移 %u 失败", entry.seg_id, payload_offset);
                    continue;
                }

                MessagePtr msg = std::make_shared<Message>();
                if (!msg->mutable_payload()->ParseFromString(payload_data))
                {
                    continue;
                }

                msg->set_offset(payload_offset);
                msg->set_length(entry.msg_len);

                msgs.push_back(msg);
            }

            DLOG("恢复完成：队列 %s, %zu 有效消息, %zu 总消息",
                 _qname.c_str(), _valid_count, _total_count);

            return msgs;
        }

        // 垃圾回收：压缩删除率>40%的段
        void gc()
        {
            // DLOG("GC检查: 队列 %s", _qname.c_str());

            std::set<int> seg_ids;
            for (auto &pair : _index)
            {
                seg_ids.insert(pair.second.seg_id);
            }

            for (int seg_id : seg_ids)
            {
                if (seg_id == _current_seg_id)
                    continue;

                size_t total = 0, deleted = 0;
                for (auto &pair : _index)
                {
                    if (pair.second.seg_id == seg_id)
                    {
                        total++;
                        if (pair.second.deleted)
                            deleted++;
                    }
                }

                if (total == 0)
                {
                    FileHelper::removeFile(segmentPath(seg_id));
                    continue;
                }

                if (total >= 100 && deleted * 10 / total > 4)
                {
                    compactSegment(seg_id);
                }
            }
            // 段压缩完成后，对WAL做检查点清理
            walCheckpoint();
        }

        void clear()
        {
            _wal_buf.close();
            _seg_buf.close();

            for (int seg_id = 0; seg_id <= _current_seg_id; seg_id++)
            {
                FileHelper::removeFile(segmentPath(seg_id));
            }
            FileHelper::removeFile(_wal_path);
            FileHelper::removeFile(_wal_path + ".tmp");

            _index.clear();
            _current_seg_id = 0;
            _current_seg_size = 0;
            _valid_count = 0;
            _total_count = 0;
        }

        size_t validCount() { return _valid_count; }
        size_t totalCount() { return _total_count; }

        // 同步WAL和段文件到磁盘（定时器调用）
        bool sync()
        {
            bool ok = true;
            if (_wal_buf.isOpen()) {
                if (!_wal_buf.sync()) {
                    DLOG("WAL sync 失败: %s", _wal_path.c_str());
                    ok = false;
                }
            }
            if (_seg_buf.isOpen()) {
                if (!_seg_buf.sync()) {
                    DLOG("段文件 sync 失败");
                    ok = false;
                }
            }
            return ok;
        }

    private:
        std::string segmentPath(int seg_id)
        {
            char buf[256];
            snprintf(buf, sizeof(buf), "%s%s.seg.%05d", _seg_dir.c_str(), _qname.c_str(), seg_id);
            return std::string(buf);
        }

        void ensureWalOpen()
        {
            if (!_wal_buf.isOpen())
            {
                FileHelper::createFile(_wal_path);
                _wal_buf.open(_wal_path);
            }
        }

        void ensureSegOpen()
        {
            if (!_seg_buf.isOpen())
            {
                std::string path = segmentPath(_current_seg_id);
                FileHelper::createFile(path);
                _seg_buf.open(path);
                _current_seg_size = FileHelper(path).size();
            }
        }

        void rotateSegment()
        {
            _seg_buf.close();
            _current_seg_id++;
            _current_seg_size = 0;
            std::string path = segmentPath(_current_seg_id);
            FileHelper::createFile(path);
            _seg_buf.open(path);
        }

        void compactSegment(int seg_id)
        {
            DLOG("GC压缩: 段 %d (队列 %s)", seg_id, _qname.c_str());

            // 1. 收集段中有效消息
            std::vector<std::string> valid_msg_ids;
            for (auto &pair : _index)
            {
                if (pair.second.seg_id == seg_id && !pair.second.deleted)
                {
                    valid_msg_ids.push_back(pair.first);
                }
            }

            if (valid_msg_ids.empty())
            {
                FileHelper::removeFile(segmentPath(seg_id));
                DLOG("GC压缩: 段 %d 全部删除，已移除文件", seg_id);
                return;
            }

            // 2. 写临时文件
            std::string old_path = segmentPath(seg_id);
            std::string tmp_path = old_path + ".tmp";

            WriteBuffer tmp_buf(4096);
            if (!tmp_buf.open(tmp_path))
            {
                DLOG("GC压缩: 无法创建临时文件 %s", tmp_path.c_str());
                return;
            }

            uint32_t new_offset = 0;
            for (auto &msg_id : valid_msg_ids)
            {
                auto &idx_entry = _index[msg_id];

                FileHelper fh(old_path);
                uint32_t payload_offset = idx_entry.offset + 4;
                std::string payload_data(idx_entry.msg_len, '\0');
                if (!fh.read(&payload_data[0], payload_offset, idx_entry.msg_len))
                {
                    DLOG("GC压缩: 读取消息 %s 失败", msg_id.c_str());
                    continue;
                }

                tmp_buf.append(reinterpret_cast<const char *>(&idx_entry.msg_len), 4);
                tmp_buf.append(payload_data.data(), idx_entry.msg_len);

                // 更新索引：新偏移
                _index[msg_id].offset = new_offset;
                new_offset += (4 + idx_entry.msg_len);
            }
            tmp_buf.sync();
            tmp_buf.close();

            // 3. 替换原段文件
            FileHelper::removeFile(old_path);
            if (!FileHelper(tmp_path).rename(old_path))
            {
                DLOG("GC压缩: 重命名临时文件失败");
                return;
            }

            DLOG("GC压缩完成: 段 %d, %zu 条有效消息", seg_id, valid_msg_ids.size());
        }

        // WAL检查点：将WAL重写为仅包含有效消息的精简版本
        void walCheckpoint()
        {
            FileHelper wal_fh(_wal_path);
            size_t wal_size = wal_fh.exists() ? wal_fh.size() : 0;
            // 仅当WAL超过64MB或存在已删除消息时才触发
            if (wal_size < MAX_SEGMENT_SIZE && _valid_count == _total_count)
                return;

            DLOG("WAL检查点: 队列 %s, WAL大小 %zu, 有效/总数 %zu/%zu",
                 _qname.c_str(), wal_size, _valid_count, _total_count);

            // 1. 关闭当前WAL buffer
            _wal_buf.close();

            // 2. 没有有效消息 → 创建空WAL
            if (_valid_count == 0)
            {
                FileHelper::removeFile(_wal_path);
                FileHelper::createFile(_wal_path);
                ensureWalOpen();
                DLOG("WAL检查点完成: 队列 %s 无有效消息, WAL已清空", _qname.c_str());
                return;
            }

            // 3. 写临时WAL文件（仅包含有效消息的INSERT条目）
            std::string tmp_path = _wal_path + ".tmp";
            WriteBuffer new_wal(4096);
            if (!new_wal.open(tmp_path))
            {
                DLOG("WAL检查点: 无法创建临时文件 %s", tmp_path.c_str());
                ensureWalOpen();
                return;
            }

            for (auto &pair : _index)
            {
                if (pair.second.deleted)
                    continue;

                auto &entry = pair.second;
                std::string seg_path = segmentPath(entry.seg_id);
                FileHelper seg_fh(seg_path);
                if (!seg_fh.exists())
                    continue;

                uint32_t payload_offset = entry.offset + 4;
                std::string payload_data(entry.msg_len, '\0');
                if (!seg_fh.read(&payload_data[0], payload_offset, entry.msg_len))
                    continue;

                // 构造WAL INSERT条目
                uint8_t wal_type = WAL_ENTRY_INSERT;
                std::string wal_body;
                wal_body.push_back(static_cast<char>(wal_type));
                wal_body.append(payload_data);

                uint32_t crc = crc32_wal(wal_body.data(), wal_body.size());
                uint32_t body_len = static_cast<uint32_t>(wal_body.size());

                new_wal.append(reinterpret_cast<const char *>(&crc), 4);
                new_wal.append(reinterpret_cast<const char *>(&body_len), 4);
                new_wal.append(wal_body.data(), wal_body.size());
            }
            new_wal.sync();
            new_wal.close();

            // 4. 原子替换旧WAL
            FileHelper::removeFile(_wal_path);
            if (!FileHelper(tmp_path).rename(_wal_path))
            {
                DLOG("WAL检查点: 重命名临时文件失败");
                FileHelper::removeFile(tmp_path);
            }

            // 5. 重新打开WAL buffer
            ensureWalOpen();

            DLOG("WAL检查点完成: 队列 %s, 新WAL大小 %zu, %zu 条消息",
                 _qname.c_str(), FileHelper(_wal_path).size(), _valid_count);
        }

        // 同步WAL和段文件到磁盘（定时器调用）
        bool sync()
        {
            bool ok = true;
            if (_wal_buf.isOpen()) {
                if (!_wal_buf.sync()) {
                    DLOG("WAL sync 失败: %s", _wal_path.c_str());
                    ok = false;
                }
            }
            if (_seg_buf.isOpen()) {
                if (!_seg_buf.sync()) {
                    DLOG("段文件 sync 失败");
                    ok = false;
                }
            }
            return ok;
        }

    private:
        std::string _basedir;
        std::string _qname;
        std::string _seg_dir;
        std::string _wal_path;

        int _current_seg_id;
        size_t _current_seg_size;
        size_t _valid_count;
        size_t _total_count;

        std::unordered_map<std::string, SegIndexEntry> _index;

        WriteBuffer _wal_buf;
        WriteBuffer _seg_buf;
    };

    // 死信回调
    using DeadLetterCallback = std::function<void(MessagePtr, const std::string &)>;

    // 投递条目（记录消息投递给谁、何时投递）
    struct DeliveryEntry
    {
        MessagePtr msg;
        uint64_t deliver_time;    // 投递时间戳（毫秒）
        std::string consumer_tag; // 投递给哪个消费者
    };

    // ============ QueueMessage ============
    class QueueMessage
    {
    public:
        using ptr = std::shared_ptr<QueueMessage>;
        static constexpr uint64_t kDefaultAckTimeoutMs = 30000; // 默认ACK超时30秒
        static constexpr uint32_t kDefaultMaxRetries = 3;       // 默认最大重试次数

        QueueMessage(DeadLetterCallback dl_cb, std::string &basedir, const std::string &qname)
            : _dlx_callback(std::move(dl_cb)),
              _seg_manager(basedir, qname),
              _qname(qname) {}

        bool recovery()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _msgs = _seg_manager.recovery();
            return true;
        }

        bool insert(const BasicProperties *bp, const std::string &body, bool queue_is_durable)
        {
            MessagePtr msg = std::make_shared<Message>();
            msg->mutable_payload()->set_body(body);
            if (bp != nullptr)
            {
                DeliveryMode mode = queue_is_durable ? bp->delivery_mode() : DeliveryMode::UNDURABLE;
                auto props = msg->mutable_payload()->mutable_properties();
                props->set_id(bp->id());
                props->set_delivery_mode(mode);
                props->set_routing_key(bp->routing_key());

                if (bp->has_ttl())
                    props->set_ttl(bp->ttl());
                if (bp->has_timestamp())
                    props->set_timestamp(bp->timestamp());
                else
                    props->set_timestamp(TimeHelper::currentTimestampMs());
                if (bp->has_dead_letter_exchange())
                    props->set_dead_letter_exchange(bp->dead_letter_exchange());
                if (bp->has_dead_letter_routing_key())
                    props->set_dead_letter_routing_key(bp->dead_letter_routing_key());
                if (bp->has_dead_letter_reason())
                    props->set_dead_letter_reason(bp->dead_letter_reason());
                if (bp->has_original_exchange())
                    props->set_original_exchange(bp->original_exchange());
                if (bp->has_original_routing_key())
                    props->set_original_routing_key(bp->original_routing_key());
                if (bp->has_retry_count())
                    props->set_retry_count(bp->retry_count());
                if (bp->has_max_retries())
                    props->set_max_retries(bp->max_retries());

                auto &src_headers = bp->headers();
                auto &dst_headers = *props->mutable_headers();
                for (const auto &kv : src_headers)
                {
                    dst_headers[kv.first] = kv.second;
                }
            }
            else
            {
                DeliveryMode mode = queue_is_durable ? DeliveryMode::DURABLE : DeliveryMode::UNDURABLE;
                auto props = msg->mutable_payload()->mutable_properties();
                props->set_id(UUIDHelper::uuid());
                props->set_delivery_mode(mode);
                props->set_routing_key("");
                props->set_timestamp(TimeHelper::currentTimestampMs());
            }  

            std::unique_lock<std::mutex> lock(_mutex);
            if (msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
            {
                msg->mutable_payload()->set_valid("1");
                if (!_seg_manager.insert(msg))
                {
                    DLOG("持久化存储消息失败: %s", body.c_str());
                    return false;
                }
            }

            _msgs.push_back(msg);
            return true;
        }

        MessagePtr front(const std::string &consumer_tag = "")
        {
            std::unique_lock<std::mutex> lock(_mutex);
            while (_msgs.size() > 0)
            {
                MessagePtr msg = _msgs.front();
                _msgs.pop_front();

                if (msg->payload().properties().has_ttl() && msg->payload().properties().has_timestamp())
                {
                    uint32_t ttl = msg->payload().properties().ttl();
                    uint64_t timestamp = msg->payload().properties().timestamp();
                    uint64_t expiration_time = timestamp + ttl;
                    if (TimeHelper::currentTimestampMs() > expiration_time)
                    {
                        DLOG("消息 %s 已过期，TTL: %u ms", msg->payload().properties().id().c_str(), ttl);
                        if (msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
                        {
                            _seg_manager.ack(msg->payload().properties().id());
                        }
                        if (_dlx_callback)
                        {
                            _dlx_callback(msg, _qname);
                        }
                        continue;
                    }
                }

                std::string msg_id = msg->payload().properties().id();
                DeliveryEntry entry;
                entry.msg = msg;
                entry.deliver_time = TimeHelper::currentTimestampMs();
                entry.consumer_tag = consumer_tag;
                _waitack_msgs[msg_id] = entry;
                return msg;
            }
            return MessagePtr();
        }

        bool remove(const std::string &msg_id)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _waitack_msgs.find(msg_id);
            if (it == _waitack_msgs.end())
            {
                DLOG("没有找到要删除的消息: %s", msg_id.c_str());
                return true;
            }

            if (it->second.msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
            {
                _seg_manager.ack(msg_id);
            }

            _waitack_msgs.erase(msg_id);
            return true;
        }

        size_t getable_count()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _msgs.size();
        }

        size_t total_count()
        {
            return _seg_manager.totalCount();
        }

        size_t durable_count()
        {
            return _seg_manager.validCount();
        }

        size_t waitack_count()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _waitack_msgs.size();
        }

        void expireFront()
        {
            // 锁内收集过期消息
            std::vector<std::pair<MessagePtr, std::string>> expired;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                while (_msgs.size() > 0)
                {
                    MessagePtr msg = _msgs.front();
                    auto &props = msg->payload().properties();
                    if (props.has_ttl() && props.has_timestamp())
                    {
                        uint32_t ttl = props.ttl();
                        uint64_t timestamp = props.timestamp();
                        uint64_t expiration_time = timestamp + ttl;
                        if (TimeHelper::currentTimestampMs() > expiration_time)
                        {
                            _msgs.pop_front();
                            ILOG("过期消息 %s TTL=%u, 触发DLX", props.id().c_str(), ttl);
                            if (msg->payload().properties().delivery_mode() == DeliveryMode::DURABLE)
                            {
                                _seg_manager.ack(msg->payload().properties().id());
                            }
                            expired.emplace_back(msg, _qname);
                            continue;
                        }
                    }
                    break;
                }
            }
            // 锁外调用回调，避免死锁
            for (auto &pair : expired)
            {
                if (_dlx_callback)
                    _dlx_callback(pair.first, pair.second);
            }
        }

        // 更新投递记录的消费者标签（在basicConsume后关联consumer_tag）
        void updateDeliveryConsumer(const std::string &msg_id, const std::string &consumer_tag)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _waitack_msgs.find(msg_id);
            if (it != _waitack_msgs.end())
            {
                it->second.consumer_tag = consumer_tag;
            }
        }

        // 按消费者标签重新入队（消费者断线时调用）
        size_t requeueByConsumer(const std::string &consumer_tag)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            size_t count = 0;
            std::vector<std::string> to_requeue;
            for (auto &pair : _waitack_msgs)
            {
                if (pair.second.consumer_tag == consumer_tag)
                {
                    to_requeue.push_back(pair.first);
                }
            }
            for (auto &msg_id : to_requeue)
            {
                auto it = _waitack_msgs.find(msg_id);
                if (it == _waitack_msgs.end()) continue;

                MessagePtr msg = it->second.msg;
                msg->mutable_payload()->mutable_properties()->set_redelivered(true);
                _msgs.push_front(msg);
                _waitack_msgs.erase(it);
                count++;
            }
            if (count > 0)
            {
                DLOG("消费者 %s 断线: %zu 条消息重新入队", consumer_tag.c_str(), count);
            }
            return count;
        }

        // 同步存储文件到磁盘
        bool sync()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _seg_manager.sync();
        }

        // 检查超时未确认消息（ACK超时检测）
        size_t checkWaitackTimeout(uint64_t timeout_ms = kDefaultAckTimeoutMs,
                                   uint32_t max_retries = kDefaultMaxRetries)
        {
            // 锁内收集超时消息，决定重试或转入死信
            std::vector<std::pair<MessagePtr, std::string>> dlx_list;
            size_t result = 0;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto now = TimeHelper::currentTimestampMs();
                std::vector<std::string> timeout_msgs;
                for (auto &pair : _waitack_msgs)
                {
                    if (now - pair.second.deliver_time > timeout_ms)
                    {
                        timeout_msgs.push_back(pair.first);
                    }
                }
                if (timeout_msgs.empty()) return 0;

                for (auto &msg_id : timeout_msgs)
                {
                    auto it = _waitack_msgs.find(msg_id);
                    if (it == _waitack_msgs.end()) continue;

                    MessagePtr msg = it->second.msg;
                    auto props = msg->mutable_payload()->mutable_properties();
                    uint32_t current_retry = props->has_retry_count() ? props->retry_count() : 0;
                    uint32_t max_retry = props->has_max_retries() ? props->max_retries() : max_retries;

                    props->set_retry_count(current_retry + 1);
                    props->set_redelivered(true);

                    if (current_retry >= max_retry)
                    {
                        ILOG("消息 %s 超过最大重试次数(%u), 转入死信", msg_id.c_str(), max_retry);
                        dlx_list.emplace_back(msg, _qname);
                        _waitack_msgs.erase(it);
                        result++;
                    }
                    else
                    {
                        DLOG("消息 %s ACK超时, 重试 %u/%u", msg_id.c_str(), current_retry + 1, max_retry);
                        _msgs.push_front(msg);
                        _waitack_msgs.erase(it);
                        result++;
                    }
                }
            }
            // 锁外调用死信回调
            for (auto &pair : dlx_list)
            {
                if (_dlx_callback)
                    _dlx_callback(pair.first, pair.second);
            }
            return result;
        }

        void gc()
        {
            _seg_manager.gc();
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _seg_manager.clear();
            _msgs.clear();
            _waitack_msgs.clear();
        }

    private:
        DeadLetterCallback _dlx_callback;
        std::mutex _mutex;
        std::string _qname;
        SegmentFileManager _seg_manager;
        std::list<MessagePtr> _msgs;
        std::unordered_map<std::string, DeliveryEntry> _waitack_msgs;
    };

    // ============ MessageManager ============
    class MessageManager
    {
    public:
        using ptr = std::shared_ptr<MessageManager>;
        MessageManager(const std::string &basedir) : _basedir(basedir) {}

        void setDeadLetterCallback(DeadLetterCallback cb)
        {
            _dlx_callback = std::move(cb);
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto &qmsg : _queue_msgs)
            {
                qmsg.second->clear();
            }
        }

        void initQueueMessage(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it != _queue_msgs.end())
                {
                    return;
                }
                qmp = std::make_shared<QueueMessage>(_dlx_callback, _basedir, qname);
                _queue_msgs.insert(std::make_pair(qname, qmp));
            }
            qmp->recovery();
        }

        void destroyQueueMessage(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    return;
                }
                qmp = it->second;
                _queue_msgs.erase(it);
            }
            qmp->clear();
        }

        bool insert(const std::string &qname, BasicProperties *bp, const std::string &body, bool queue_is_durable)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("向队列%s新增消息失败：没有找到消息管理句柄!", qname.c_str());
                    return false;
                }
                qmp = it->second;
            }
            return qmp->insert(bp, body, queue_is_durable);
        }

        MessagePtr front(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("获取队列%s队首消息失败：没有找到消息管理句柄!", qname.c_str());
                    return MessagePtr();
                }
                qmp = it->second;
            }
            return qmp->front();
        }

        void ack(const std::string &qname, const std::string &msg_id)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("确认队列%s消息%s失败：没有找到消息管理句柄!", qname.c_str(), msg_id.c_str());
                    return;
                }
                qmp = it->second;
            }
            qmp->remove(msg_id);
        }

        size_t getable_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("获取队列%s待推送消息数量失败：没有找到消息管理句柄!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->getable_count();
        }

        size_t total_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("获取队列%s总持久化消息数量失败：没有找到消息管理句柄!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->total_count();
        }

        size_t durable_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("获取队列%s有效持久化消息数量失败：没有找到消息管理句柄!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->durable_count();
        }

        size_t waitack_count(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    DLOG("获取队列%s待确认消息数量失败：没有找到消息管理句柄!", qname.c_str());
                    return 0;
                }
                qmp = it->second;
            }
            return qmp->waitack_count();
        }

        void expireMessages(const std::string &qname)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end())
                {
                    return;
                }
                qmp = it->second;
            }
            qmp->expireFront();
            qmp->checkWaitackTimeout();
            qmp->gc();
        }

        // 同步所有队列的存储文件到磁盘
        void syncAll()
        {
            std::vector<QueueMessage::ptr> queues;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                for (auto &pair : _queue_msgs) {
                    queues.push_back(pair.second);
                }
            }
            for (auto &qmp : queues) {
                qmp->sync();
            }
        }

        void updateDeliveryConsumer(const std::string &qname, const std::string &msg_id, const std::string &consumer_tag)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end()) return;
                qmp = it->second;
            }
            qmp->updateDeliveryConsumer(msg_id, consumer_tag);
        }

        size_t requeueByConsumer(const std::string &qname, const std::string &consumer_tag)
        {
            QueueMessage::ptr qmp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _queue_msgs.find(qname);
                if (it == _queue_msgs.end()) return 0;
                qmp = it->second;
            }
            return qmp->requeueByConsumer(consumer_tag);
        }

    private:
        std::mutex _mutex;
        DeadLetterCallback _dlx_callback;
        std::string _basedir;
        std::unordered_map<std::string, QueueMessage::ptr> _queue_msgs;
    };
}

#endif
