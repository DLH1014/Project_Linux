#ifndef __M_CHANNEL_H__
#define __M_CHANNEL_H__
#include "muduo/net/TcpConnection.h"
#include "muduo/proto/codec.h"
#include "muduo/proto/dispatcher.h"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "../mqcommon/mq_threadpool.hpp"
#include "mq_consumer.hpp"
#include "mq_host.hpp"
#include "mq_route.hpp"

namespace bitmq
{
    using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
    using openChannelRequestPtr = std::shared_ptr<openChannelRequest>;
    using closeChannelRequestPtr = std::shared_ptr<closeChannelRequest>;
    using declareExchangeRequestPtr = std::shared_ptr<declareExchangeRequest>;
    using deleteExchangeRequestPtr = std::shared_ptr<deleteExchangeRequest>;
    using declareQueueRequestPtr = std::shared_ptr<declareQueueRequest>;
    using deleteQueueRequestPtr = std::shared_ptr<deleteQueueRequest>;
    using queueBindRequestPtr = std::shared_ptr<queueBindRequest>;
    using queueUnBindRequestPtr = std::shared_ptr<queueUnBindRequest>;
    using basicPublishRequestPtr = std::shared_ptr<basicPublishRequest>;
    using basicAckRequestPtr = std::shared_ptr<basicAckRequest>;
    using basicConsumeRequestPtr = std::shared_ptr<basicConsumeRequest>;
    using basicCancelRequestPtr = std::shared_ptr<basicCancelRequest>;
    using basicConfirmSelectRequestPtr = std::shared_ptr<basicConfirmSelectRequest>;
    using basicConfirmResponsePtr = std::shared_ptr<basicConfirmResponse>;
    class Channel
    {
    public:
        using ptr = std::shared_ptr<Channel>;
        Channel(const std::string &id,
                const VirtualHost::ptr &host,
                const ConsumerManager::ptr &cmp,
                const ProtobufCodecPtr &codec,
                const muduo::net::TcpConnectionPtr &conn,
                const threadpool::ptr &pool) : _cid(id), _conn(conn), _codec(codec), _cmp(cmp), _host(host), _pool(pool)
        {
            DLOG("new Channel: %p", this);
        }
        ~Channel()
        {
            if (_consumer.get() != nullptr)
            {
                // 拷贝出需要的数据，将清理任务抛入线程池异步执行
                // 避免在析构链（可能持有 ConnectionManager::_mutex）中直接获取其他锁
                std::string tag = _consumer->tag;
                std::string qname = _consumer->qname;
                auto host = _host;
                auto cmp = _cmp;
                if (_pool)
                {
                    _pool->push([tag, qname, host, cmp]()
                                {
                                    host->requeueConsumerMessages(tag, qname);
                                    cmp->remove(tag, qname);
                                });
                }
            }
            DLOG("del Channel: %p", this);
        }
        // 交换机的声明与删除
        void declareExchange(const declareExchangeRequestPtr &req)
        {
            bool ret = _host->declareExchange(req->exchange_name(),
                                              req->exchange_type(), req->durable(),
                                              req->auto_delete(), req->args());
            return basicResponse(ret, req->rid(), req->cid());
        }
        void deleteExchange(const deleteExchangeRequestPtr &req)
        {
            _host->deleteExchange(req->exchange_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 队列的声明与删除
        void declareQueue(const declareQueueRequestPtr &req)
        {
            bool ret = _host->declareQueue(req->queue_name(),
                                           req->durable(), req->exclusive(),
                                           req->auto_delete(), req->args());
            if (ret == false)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            _cmp->initQueueConsumer(req->queue_name()); // 初始化队列的消费者管理句柄
            return basicResponse(true, req->rid(), req->cid());
        }
        void deleteQueue(const deleteQueueRequestPtr &req)
        {
            _cmp->destroyQueueConsumer(req->queue_name());
            _host->deleteQueue(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 队列的绑定与解除绑定
        void queueBind(const queueBindRequestPtr &req)
        {
            bool ret = _host->bind(req->exchange_name(),
                                   req->queue_name(), req->binding_key());
            return basicResponse(ret, req->rid(), req->cid());
        }
        void queueUnBind(const queueUnBindRequestPtr &req)
        {
            _host->unBind(req->exchange_name(), req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 消息的发布
        void basicPublish(const basicPublishRequestPtr &req)
        {
            // 1. 判断交换机是否存在
            auto ep = _host->selectExchange(req->exchange_name());
            if (ep.get() == nullptr)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            // 2. 通过 VirtualHost 的路由引擎分发消息到绑定的队列
            BasicProperties *properties = nullptr;
            std::string routing_key;
            if (req->has_properties())
            {
                properties = req->mutable_properties();
                routing_key = properties->routing_key();
            }
            _host->routeToExchange(req->exchange_name(), properties, req->body());
            // 3. 向所有匹配的队列推送消费任务（异步投递）
            MsgQueueBindingMap mqbm = _host->exchangeBindings(req->exchange_name());
            for (auto &binding : mqbm)
            {
                if (Router::route(ep->type, routing_key, binding.second->binding_key))
                {
                    auto task = std::bind(&Channel::consume, this, binding.first);
                    _pool->push(task);
                }
            }
            // 4. confirm 模式下不立即回复，存储 delivery_tag 等待定时器刷盘后统一确认
            if (_confirm_mode && req->delivery_tag() > 0) {
                _pending_tags.push_back(req->delivery_tag());
                return;
            }
            return basicResponse(true, req->rid(), req->cid());
        }
        // 消息的确认
        void basicAck(const basicAckRequestPtr &req)
        {
            _host->basicAck(req->queue_name(), req->message_id());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 订阅队列消息
        void basicConsume(const basicConsumeRequestPtr &req)
        {
            // 1. 判断队列是否存在
            bool ret = _host->existsQueue(req->queue_name());
            if (ret == false)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            // 2. 创建队列的消费者
            auto cb = std::bind(&Channel::callback, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
            // 创建了消费者之后，当前的channel角色就是个消费者
            _consumer = _cmp->create(req->consumer_tag(), req->queue_name(), req->auto_ack(), cb);
            return basicResponse(true, req->rid(), req->cid());
        }
        // 取消订阅
        void basicCancel(const basicCancelRequestPtr &req)
        {
            _cmp->remove(req->consumer_tag(), req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }
        // 启用 Publisher Confirm 模式
        void basicConfirmSelect(const basicConfirmSelectRequestPtr &req)
        {
            _confirm_mode = true;
            return basicResponse(true, req->rid(), req->cid());
        }
        // 发送所有待确认的 delivery_tag（定时器刷盘后调用）
        void notifyPendingConfirms()
        {
            if (!_confirm_mode || _pending_tags.empty()) return;
            uint32_t max_tag = 0;
            for (auto tag : _pending_tags) {
                if (tag > max_tag) max_tag = tag;
            }
            basicConfirmResponse resp;
            resp.set_cid(_cid);
            resp.set_delivery_tag(max_tag);
            resp.set_multiple(true);
            resp.set_ack(true);
            muduo::net::Buffer buf;
            ProtobufCodec::fillEmptyBuffer(&buf, resp);
            _conn->send(buf.toStringPiece());
            _pending_tags.clear();
        }

    private:
        void callback(const std::string tag, const BasicProperties *bp, const std::string &body)
        {
            // 针对参数组织出推送消息请求，将消息推送给channel对应的客户端
            basicConsumeResponse resp;
            resp.set_cid(_cid);
            resp.set_body(body);
            resp.set_consumer_tag(tag);
            if (bp)
            {
                resp.mutable_properties()->set_id(bp->id());
                resp.mutable_properties()->set_delivery_mode(bp->delivery_mode());
                resp.mutable_properties()->set_routing_key(bp->routing_key());
                if (bp->has_redelivered())
                    resp.mutable_properties()->set_redelivered(bp->redelivered());
            }
            muduo::net::Buffer buf;
            ProtobufCodec::fillEmptyBuffer(&buf, resp);
            _conn->send(buf.toStringPiece());
        }
        void consume(const std::string &qname)
        {
            // 1. 先检查队列是否有消费者，没有则跳过（避免消息被弹出但无人消费）
            if (_cmp->empty(qname))
            {
                DLOG("执行消费任务失败，%s 队列没有消费者！", qname.c_str());
                return;
            }
            // 2. 从队列中取出一条消息
            MessagePtr mp = _host->basicConsume(qname);
            if (mp.get() == nullptr)
            {
                DLOG("执行消费任务失败，%s 队列没有消息！", qname.c_str());
                return;
            }
            // 3. 从队列订阅者中取出一个订阅者
            Consumer::ptr cp = _cmp->choose(qname);
            if (cp.get() == nullptr)
            {
                DLOG("执行消费任务失败，%s 队列没有消费者！", qname.c_str());
                return;
            }
            // 4. 关联消费者标签（用于断线重投）
            _host->updateDeliveryConsumer(qname, mp->payload().properties().id(), cp->tag);
            // 5. 调用订阅者对应的消息处理函数，实现消息的推送
            cp->callback(cp->tag, mp->mutable_payload()->mutable_properties(), mp->payload().body());
            // 6. 判断如果订阅者是自动确认---不需要等待确认，直接删除消息，否则需要外部收到消息确认后再删除
            if (cp->auto_ack)
                _host->basicAck(qname, mp->payload().properties().id());
        }
        void basicResponse(bool ok, const std::string &rid, const std::string &cid)
        {
            basicCommonResponse resp;
            resp.set_rid(rid);
            resp.set_cid(cid);
            resp.set_ok(ok);
            muduo::net::Buffer buf;
            ProtobufCodec::fillEmptyBuffer(&buf, resp);
            _conn->send(buf.toStringPiece());
        }

    private:
        std::string _cid;
        bool _confirm_mode = false;
        std::vector<uint32_t> _pending_tags;
        Consumer::ptr _consumer;
        muduo::net::TcpConnectionPtr _conn;
        ProtobufCodecPtr _codec;
        ConsumerManager::ptr _cmp;
        VirtualHost::ptr _host;
        threadpool::ptr _pool;
    };

    class ChannelManager
    {
    public:
        using ptr = std::shared_ptr<ChannelManager>;
        ChannelManager() {}
        bool openChannel(const std::string &id,
                         const VirtualHost::ptr &host,
                         const ConsumerManager::ptr &cmp,
                         const ProtobufCodecPtr &codec,
                         const muduo::net::TcpConnectionPtr &conn,
                         const threadpool::ptr &pool)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channels.find(id);
            if (it != _channels.end())
            {
                DLOG("信道：%s 已经存在!", id.c_str());
                return false;
            }
            auto channel = std::make_shared<Channel>(id, host, cmp, codec, conn, pool);
            _channels.insert(std::make_pair(id, channel));
            return true;
        }
        void closeChannel(const std::string &id)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _channels.erase(id);
        }
        Channel::ptr getChannel(const std::string &id)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channels.find(id);
            if (it == _channels.end())
            {
                return Channel::ptr();
            }
            return it->second;
        }
        void foreachChannel(std::function<void(Channel::ptr)> cb)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto &pair : _channels) {
                cb(pair.second);
            }
        }

    private:
        std::mutex _mutex;
        std::unordered_map<std::string, Channel::ptr> _channels;
    };
}

#endif