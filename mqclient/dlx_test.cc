#include "mq_connection.hpp"

int main()
{
    // 1. 实例化异步工作线程
    bitmq::AsyncWorker::ptr awp = std::make_shared<bitmq::AsyncWorker>();
    // 2. 实例化连接对象
    bitmq::Connection::ptr conn = std::make_shared<bitmq::Connection>("127.0.0.1", 8085, awp);
    // 3. 创建信道
    bitmq::Channel::ptr channel = conn->openChannel();
    google::protobuf::Map<std::string, std::string> args;

    // 4. 创建死信交换机 dlx_exchange 和死信队列 dlx_queue
    channel->declareExchange("dlx_exchange", bitmq::ExchangeType::FANOUT, true, false, args);
    channel->declareQueue("dlx_queue", true, false, false, args);
    channel->queueBind("dlx_exchange", "dlx_queue", "dlx_key");

    // 5. 创建主交换机 main_exchange
    channel->declareExchange("main_exchange", bitmq::ExchangeType::FANOUT, true, false, args);

    // 6. 创建主队列，设置 x-dead-letter-exchange 指向 dlx_exchange
    google::protobuf::Map<std::string, std::string> queue_args;
    queue_args["x-dead-letter-exchange"] = "dlx_exchange";
    queue_args["x-dead-letter-routing-key"] = "dlx_key";
    channel->declareQueue("main_queue", true, false, false, queue_args);
    channel->queueBind("main_exchange", "main_queue", "");

    std::cout << "DLX 环境配置完成" << std::endl;

    // 7. 向 main_exchange 发送一条带 TTL 的消息（50ms 后过期）
    bitmq::BasicProperties bp;
    bp.set_id(bitmq::UUIDHelper::uuid());
    bp.set_delivery_mode(bitmq::DeliveryMode::DURABLE);
    bp.set_routing_key("");
    bp.set_ttl(50); // 50ms TTL
    bp.set_timestamp(bitmq::TimeHelper::currentTimestampMs());
    channel->basicPublish("main_exchange", &bp, "这是一条即将过期的消息-DLX测试xxxxxxxx");

    std::cout << "已发送 TTL=50ms 的消息: " << bp.id() << std::endl;

    // 8. 等待 200ms 让消息过期
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    std::cout << "等待 200ms 完毕" << std::endl;

    // 9. 尝试从 dlx_queue 消费过期消息
    bool found = false;
    auto cb = [&found](bitmq::Channel::ptr &ch, const std::string tag,
                       const bitmq::BasicProperties *bp, const std::string &body)
    {
        std::cout << "DLX 消费到消息: " << body << std::endl;
        if (bp)
        {
            std::cout << "  消息ID: " << bp->id() << std::endl;
            std::cout << "  死信原因: " << bp->dead_letter_reason() << std::endl;
            std::cout << "  重试次数: " << bp->retry_count() << std::endl;
            if (bp->dead_letter_reason() == bitmq::DeadLetterReason::TTL_EXPIRED)
            {
                std::cout << "  [PASS] 死信原因为 TTL_EXPIRED" << std::endl;
            }
        }
        found = true;
        ch->basicAck(bp->id());
    };
    auto functor = std::bind(cb, channel, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
    channel->basicConsume("dlx_consumer", "dlx_queue", false, functor);

    // 10. 等一会，等待消费回调执行
    std::this_thread::sleep_for(std::chrono::seconds(1));

    // 11. 验证
    if (found)
    {
        std::cout << "\n=== DLX 测试通过！过期消息已成功路由到死信队列 ===" << std::endl;
    }
    else
    {
        // 尝试主动推送消费任务：再发布一条消息触发消费
        bitmq::BasicProperties trigger_bp;
        trigger_bp.set_id(bitmq::UUIDHelper::uuid());
        trigger_bp.set_delivery_mode(bitmq::DeliveryMode::UNDURABLE);
        trigger_bp.set_routing_key("");
        channel->basicPublish("main_exchange", &trigger_bp, "trigger");
        std::this_thread::sleep_for(std::chrono::seconds(1));

        if (found)
        {
            std::cout << "\n=== DLX 测试通过！过期消息已成功路由到死信队列 ===" << std::endl;
        }
        else
        {
            std::cout << "\n=== DLX 测试失败：未在死信队列中收到过期消息 ===" << std::endl;
        }
    }

    conn->closeChannel(channel);
    return found ? 0 : 1;
}
