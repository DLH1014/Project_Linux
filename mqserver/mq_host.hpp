#ifndef __M_HOST_H__
#define __M_HOST_H__
#include "mq_exchange.hpp"
#include "mq_queue.hpp"
#include "mq_binding.hpp"
#include "mq_message.hpp"
#include "mq_route.hpp"


namespace bitmq {

    class VirtualHost : public std::enable_shared_from_this<VirtualHost> {
        public:
            using ptr = std::shared_ptr<VirtualHost>;
            VirtualHost(const std::string &hname, const std::string &basedir, const std::string &dbfile):
                _host_name(hname),
                _emp(std::make_shared<ExchangeManager>(dbfile)),
                _mqmp(std::make_shared<MsgQueueManager>(dbfile)),
                _bmp(std::make_shared<BindingManager>(dbfile)) {
                // 创建MessageManager，设置死信回调
                _mmp = std::make_shared<MessageManager>(basedir);
                _mmp->setDeadLetterCallback([this](MessagePtr msg, const std::string &qname) {
                    msg->mutable_payload()->mutable_properties()->set_dead_letter_reason(DeadLetterReason::TTL_EXPIRED);
                    this->deadLetterPublish(msg, qname, "", "");
                });
                //获取到所有的队列信息，通过队列名称恢复历史消息数据
                QueueMap qm = _mqmp->allQueues();
                for (auto &q : qm) {
                    _mmp->initQueueMessage(q.first);
                }
            }
            bool declareExchange(const std::string &name,
                ExchangeType type, bool durable, bool auto_delete,
                const google::protobuf::Map<std::string, std::string> &args) {
                
                return _emp->declareExchange(name, type, durable, auto_delete, args);
            }
            void deleteExchange(const std::string &name) {
                //删除交换机的时候，需要将交换机相关的绑定信息也删除掉。
                _bmp->removeExchangeBindings(name);
                return _emp->deleteExchange(name);
            }
            bool existsExchange(const std::string &name) {
                return _emp->exists(name);
            }
            Exchange::ptr selectExchange(const std::string &ename) {
                return _emp->selectExchange(ename);
            }

            bool declareQueue(const std::string &qname, 
                bool qdurable, 
                bool qexclusive,
                bool qauto_delete,
                const google::protobuf::Map<std::string, std::string> &qargs) {
                //初始化队列的消息句柄（消息的存储管理）
                //队列的创建
                _mmp->initQueueMessage(qname);
                return _mqmp->declareQueue(qname, qdurable, qexclusive, qauto_delete, qargs);
            }
            void deleteQueue(const std::string &name) {
                //删除的时候队列相关的数据有两个：队列的消息，队列的绑定信息
                _mmp->destroyQueueMessage(name);
                _bmp->removeMsgQueueBindings(name);
                return _mqmp->deleteQueue(name);
            }
            bool existsQueue(const std::string &name) {
                return _mqmp->exists(name);
            }
            QueueMap allQueues() {
                return _mqmp->allQueues();
            }

            bool bind(const std::string &ename, const std::string &qname, const std::string &key) {
                Exchange::ptr ep = _emp->selectExchange(ename);
                if (ep.get() == nullptr) {
                    DLOG("进行队列绑定失败，交换机%s不存在！", ename.c_str());
                    return false;
                }
                MsgQueue::ptr mqp = _mqmp->selectQueue(qname);
                if (mqp.get() == nullptr) {
                    DLOG("进行队列绑定失败，队列%s不存在！", qname.c_str());
                    return false;
                }
                return _bmp->bind(ename, qname, key, ep->durable && mqp->durable);
            }
            void unBind(const std::string &ename, const std::string &qname) {
                return _bmp->unBind(ename, qname);
            }
            MsgQueueBindingMap exchangeBindings(const std::string &ename) {
                return _bmp->getExchangeBindings(ename);
            }
            bool existsBinding(const std::string &ename, const std::string &qname) {
                return _bmp->exists(ename, qname);
            }


            bool basicPublish(const std::string &qname, BasicProperties *bp, const std::string &body) {
                MsgQueue::ptr mqp = _mqmp->selectQueue(qname);
                if (mqp.get() == nullptr) {
                    DLOG("发布消息失败，队列%s不存在！", qname.c_str());
                    return false;
                }
                return _mmp->insert(qname, bp, body, mqp->durable);
            }
            MessagePtr basicConsume(const std::string &qname) {
                return _mmp->front(qname);
            }
            size_t getableCount(const std::string &qname) {
                return _mmp->getable_count(qname);
            }
            void basicAck(const std::string &qname, const std::string &msgid) {
                return _mmp->ack(qname, msgid);
            }

            // 更新投递记录的消费者关联
            void updateDeliveryConsumer(const std::string &qname, const std::string &msg_id, const std::string &consumer_tag) {
                _mmp->updateDeliveryConsumer(qname, msg_id, consumer_tag);
            }

            // 消费者断线：将该消费者在该队列中未ACK的消息重新入队
            void requeueConsumerMessages(const std::string &consumer_tag, const std::string &qname) {
                _mmp->requeueByConsumer(qname, consumer_tag);
            }

            // 通过交换机路由消息到绑定的队列
            bool routeToExchange(const std::string &ename, BasicProperties *bp, const std::string &body) {
                auto ep = _emp->selectExchange(ename);
                if (ep.get() == nullptr) {
                    DLOG("路由消息失败：交换机 %s 不存在！", ename.c_str());
                    return false;
                }
                MsgQueueBindingMap mqbm = _bmp->getExchangeBindings(ename);
                std::string routing_key = bp ? bp->routing_key() : "";
                for (auto &binding : mqbm) {
                    if (Router::route(ep->type, routing_key, binding.second->binding_key)) {
                        MsgQueue::ptr mqp = _mqmp->selectQueue(binding.first);
                        if (mqp.get() != nullptr) {
                            _mmp->insert(binding.first, bp, body, mqp->durable);
                        }
                    }
                }
                return true;
            }

            // 死信发布方法
            bool deadLetterPublish(MessagePtr msg, const std::string &queue_name,
                                   const std::string &original_exchange, const std::string &original_routing_key) {
                if (!msg) return false;

                const auto& props = msg->payload().properties();
                std::string dlx = props.dead_letter_exchange();
                std::string dlrk = props.dead_letter_routing_key();
                DLOG("deadLetterPublish: 消息=%s, 消息DLX=%s, 队列=%s",
                     props.id().c_str(), dlx.c_str(), queue_name.c_str());

                // 如果消息未设置死信交换机，尝试从队列配置获取
                if (dlx.empty() && !queue_name.empty()) {
                    MsgQueue::ptr q = _mqmp->selectQueue(queue_name);
                    if (q.get() != nullptr) {
                        dlx = q->getDeadLetterExchange();
                        if (dlrk.empty()) {
                            dlrk = q->getDeadLetterRoutingKey();
                        }
                    }
                }

                if (dlx.empty()) {
                    DLOG("消息 %s 未配置死信交换机，丢弃", props.id().c_str());
                    return false;
                }

                // 检查死信交换机是否存在
                if (!_emp->exists(dlx)) {
                    DLOG("死信交换机 %s 不存在，消息 %s 丢弃", dlx.c_str(), props.id().c_str());
                    return false;
                }

                // 构造新的BasicProperties
                BasicProperties new_props;
                new_props.set_id(UUIDHelper::uuid());
                new_props.set_delivery_mode(props.delivery_mode());
                new_props.set_routing_key(dlrk.empty() ? original_routing_key : dlrk);
                new_props.set_original_exchange(original_exchange.empty() ? props.original_exchange() : original_exchange);
                new_props.set_original_routing_key(original_routing_key.empty() ? props.original_routing_key() : original_routing_key);
                new_props.set_dead_letter_reason(props.dead_letter_reason());
                new_props.set_timestamp(TimeHelper::currentTimestampMs());

                // 复制headers
                for (const auto &kv : props.headers()) {
                    (*new_props.mutable_headers())[kv.first] = kv.second;
                }

                ILOG("死信消息 %s (原消息 %s) -> 交换机 %s, 路由键 %s",
                     new_props.id().c_str(), props.id().c_str(),
                     dlx.c_str(), new_props.routing_key().c_str());

                return routeToExchange(dlx, &new_props, msg->payload().body());
            }

            // 检查所有队列队首的过期消息，触发死信路由
            void expireMessages() {
                // DLOG("过期消息检查开始");
                QueueMap qm = _mqmp->allQueues();
                for (auto &q : qm) {
                    _mmp->expireMessages(q.first);
                }
            }

            // 同步所有队列的WAL和段文件到磁盘
            void syncAllMessages() {
                _mmp->syncAll();
            }

            void clear() {
                _emp->clear();
                _mqmp->clear();
                _bmp->clear();
                _mmp->clear();
            }
        private:
            std::string _host_name;
            ExchangeManager::ptr _emp;
            MsgQueueManager::ptr _mqmp;
            BindingManager::ptr _bmp;
            MessageManager::ptr _mmp;
    };
}

#endif