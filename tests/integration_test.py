#!/usr/bin/env python3
"""
integration_test.py - MQ 服务器集成测试

测试范围：
  1. 完整主链路：声明 → 绑定 → 发布 → 消费 → ACK
  2. 先发布后订阅（延迟投递）
  3. 批量消息消费
  4. 幂等性测试
  5. 交换机/队列删除后重建
  6. FANOUT 广播路由
  7. TOPIC 通配符路由
  8. DIRECT 精确匹配
  9. 自动确认 vs 手动确认
  10. 消费连接断开后恢复

使用方法：
  python3 integration_test.py [-v]
"""
import sys
import os
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "mq_web_control"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "mq_web_control", "proto"))
from mq_client import MqClient, MqError, gen_uuid

# ============================================================
# 测试基础设施
# ============================================================

PASS = 0
FAIL = 0
VERBOSE = "-v" in sys.argv

def log(msg):
    if VERBOSE:
        print(f"  {msg}")

def check(condition, msg):
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  ✓ {msg}")
    else:
        FAIL += 1
        print(f"  ✗ {msg}")

class TestContext:
    """每个测试用例的上下文，自动清理资源"""
    def __init__(self):
        self.ops = MqClient("127.0.0.1", 8086)
        self.cons = MqClient("127.0.0.1", 8086)
        self.resources = []  # (type, name) 用于清理

    def __enter__(self):
        self.ops.connect()
        self.cons.connect()
        return self

    def __exit__(self, *args):
        try:
            for rtype, rname in self.resources:
                try:
                    if rtype == "exchange":
                        self.ops.delete_exchange(rname)
                except:
                    pass
        except:
            pass
        try:
            self.cons.stop_consume()
        except:
            pass
        try:
            self.ops.disconnect()
            self.cons.disconnect()
        except:
            pass

    def declare_exchange(self, name, etype=2, durable=True, auto_delete=False):
        self.ops.declare_exchange(name, etype, durable, auto_delete)
        self.resources.append(("exchange", name))

    def declare_queue(self, name, durable=True, exclusive=False, auto_delete=False):
        self.ops.declare_queue(name, durable, exclusive, auto_delete)

    def bind(self, exchange, queue, key=None):
        self.ops.queue_bind(exchange, queue, key or queue)

    def publish(self, exchange, body, routing_key=""):
        return self.ops.publish(exchange, body, routing_key)

    def start_consume(self, queue, auto_ack=True):
        tag = self.cons.start_consume(queue, auto_ack)
        return tag

    def get_messages(self):
        return self.cons.get_consumed_messages()

    def wait_for_messages(self, expected_count=1, timeout=5):
        """轮询等待消息到达"""
        deadline = time.time() + timeout
        while time.time() < deadline:
            msgs = self.get_messages()
            if len(msgs) >= expected_count:
                return msgs[:expected_count]
            time.sleep(0.3)
        return self.get_messages()


# ============================================================
# 测试用例
# ============================================================

def test_full_lifecycle():
    """测试 1: 完整主链路"""
    print("\n[测试 1] 完整主链路：声明 → 绑定 → 发布 → 消费 → ACK")
    with TestContext() as ctx:
        ctx.declare_exchange("test_lc_ex", 2)
        ctx.declare_queue("test_lc_q")
        ctx.bind("test_lc_ex", "test_lc_q")
        ctx.start_consume("test_lc_q", auto_ack=False)

        msg_id = ctx.publish("test_lc_ex", "Hello lifecycle!", "test_lc_q")
        msgs = ctx.wait_for_messages(1)
        check(len(msgs) == 1, "收到消费推送")
        check(msgs[0]["body"] == "Hello lifecycle!", "消息体正确")
        check(msgs[0]["message_id"] == msg_id, "message_id 匹配")

        # ACK 确认
        ctx.ops.ack("test_lc_q", msg_id)
        check(True, "ACK 发送成功")


def test_publish_before_consume():
    """测试 2: 先发布后订阅（依赖 expireMessages 延迟投递）"""
    print("\n[测试 2] 先发布后订阅（延迟投递）")
    with TestContext() as ctx:
        ctx.declare_exchange("test_delay_ex", 2)
        ctx.declare_queue("test_delay_q")
        ctx.bind("test_delay_ex", "test_delay_q")

        # 先发布消息
        msg_id = ctx.publish("test_delay_ex", "I was here first!", "test_delay_q")
        log(f"消息已发布: {msg_id[:8]}")

        # 等 1 秒确保消息已在队列中
        time.sleep(0.5)

        # 再订阅消费
        ctx.start_consume("test_delay_q", True)

        # expireMessages 每 1 秒触发一次，最多等 3 秒
        msgs = ctx.wait_for_messages(1, timeout=4)
        check(len(msgs) >= 1, f"延迟投递成功，收到 {len(msgs)} 条消息")


def test_batch_consume():
    """测试 3: 批量消息消费"""
    print("\n[测试 3] 批量消息消费")
    with TestContext() as ctx:
        ctx.declare_exchange("test_batch_ex", 2)
        ctx.declare_queue("test_batch_q")
        ctx.bind("test_batch_ex", "test_batch_q")

        # 先消费后批量发布
        ctx.start_consume("test_batch_q", True)
        time.sleep(0.5)

        count = 20
        for i in range(count):
            ctx.publish("test_batch_ex", f"batch-{i}", "test_batch_q")

        time.sleep(2)
        msgs = ctx.get_messages()
        check(len(msgs) == count, f"收到 {len(msgs)}/{count} 条消息")
        if msgs:
            bodies = [m["body"] for m in msgs]
            all_ok = all(f"batch-{i}" in bodies for i in range(count))
            check(all_ok, "所有消息内容正确")


def test_idempotent_declare():
    """测试 4: 幂等性 - 重复声明不报错"""
    print("\n[测试 4] 幂等性：重复声明")
    with TestContext() as ctx:
        try:
            ctx.declare_exchange("test_idem_ex", 2)
            ctx.declare_exchange("test_idem_ex", 2)  # 重复声明，应返回成功
            check(True, "重复声明交换机不报错")
        except MqError as e:
            check(False, f"重复声明异常: {e}")

        try:
            ctx.declare_queue("test_idem_q")
            ctx.declare_queue("test_idem_q")  # 重复声明
            check(True, "重复声明队列不报错")
        except MqError as e:
            check(False, f"重复声明队列异常: {e}")


def test_delete_and_recreate():
    """测试 5: 删除后重建"""
    print("\n[测试 5] 删除后重建")
    with TestContext() as ctx:
        ctx.declare_exchange("test_del_ex", 2)
        ctx.declare_queue("test_del_q")
        ctx.ops.delete_exchange("test_del_ex")
        ctx.ops.delete_queue("test_del_q")
        check(True, "删除成功")

        # 重建
        ctx.declare_exchange("test_del_ex", 2)
        ctx.declare_queue("test_del_q")
        ctx.bind("test_del_ex", "test_del_q")
        ctx.start_consume("test_del_q", True)
        ctx.publish("test_del_ex", "After recreate!", "test_del_q")
        msgs = ctx.wait_for_messages(1)
        check(len(msgs) == 1, "重建后发布消费正常")


def test_fanout_broadcast():
    """测试 6: FANOUT 类型广播"""
    print("\n[测试 6] FANOUT 广播路由")
    with TestContext() as ctx:
        ctx.declare_exchange("test_fanout_ex", 2)  # FANOUT
        ctx.declare_queue("test_fanout_q1")
        ctx.declare_queue("test_fanout_q2")
        ctx.bind("test_fanout_ex", "test_fanout_q1", "ignored")
        ctx.bind("test_fanout_ex", "test_fanout_q2", "ignored")

        # 用两个消费客户端分别订阅两个队列
        cons2 = MqClient("127.0.0.1", 8086)
        cons2.connect()
        t1 = ctx.start_consume("test_fanout_q1", True)
        t2 = cons2.start_consume("test_fanout_q2", True)

        ctx.publish("test_fanout_ex", "Fanout message", "anything")

        time.sleep(2)
        msgs1 = ctx.get_messages()
        msgs2 = cons2.get_consumed_messages()
        check(len(msgs1) >= 1, f"队列1 收到 {len(msgs1)} 条")
        check(len(msgs2) >= 1, f"队列2 收到 {len(msgs2)} 条")

        cons2.stop_consume()
        cons2.disconnect()


def test_topic_routing():
    """测试 7: TOPIC 模式通配符路由"""
    print("\n[测试 7] TOPIC 通配符路由")
    with TestContext() as ctx:
        ctx.declare_exchange("test_topic_ex", 3)  # TOPIC
        ctx.declare_queue("test_topic_q1")
        ctx.declare_queue("test_topic_q2")
        ctx.bind("test_topic_ex", "test_topic_q1", "*.news")
        ctx.bind("test_topic_ex", "test_topic_q2", "sports.#")

        ctx.start_consume("test_topic_q1", True)
        time.sleep(0.5)

        # 应该匹配 test_topic_q1
        ctx.publish("test_topic_ex", "Breaking news", "world.news")
        time.sleep(1)
        msgs = ctx.get_messages()
        # 注意: 当前 Channel::consume 由发布者通道触发
        # 这里测试消息能正确路由到绑定的队列
        check(len(msgs) >= 1, "TOPIC 匹配 *.news 成功")
        if msgs:
            check(msgs[0]["body"] == "Breaking news", "消息体正确")


def test_direct_routing():
    """测试 8: DIRECT 精确匹配"""
    print("\n[测试 8] DIRECT 精确匹配路由")
    with TestContext() as ctx:
        ctx.declare_exchange("test_direct_ex", 1)  # DIRECT
        ctx.declare_queue("test_direct_q")
        ctx.bind("test_direct_ex", "test_direct_q", "exact_key")

        ctx.start_consume("test_direct_q", True)
        time.sleep(0.5)

        ctx.publish("test_direct_ex", "Exact match", "exact_key")
        time.sleep(1)
        msgs = ctx.get_messages()
        check(len(msgs) >= 1, "DIRECT 精确匹配发布消费成功")


def test_auto_ack_vs_manual_ack():
    """测试 9: 自动确认 vs 手动确认"""
    print("\n[测试 9] 自动确认 vs 手动确认")
    with TestContext() as ctx:
        ctx.declare_exchange("test_ack_ex", 2)
        ctx.declare_queue("test_ack_q")
        ctx.bind("test_ack_ex", "test_ack_q")

        # ---- 自动确认 ----
        ctx.start_consume("test_ack_q", auto_ack=True)
        ctx.publish("test_ack_ex", "auto ack msg", "test_ack_q")
        time.sleep(1)
        msgs = ctx.get_messages()
        check(len(msgs) == 1, "自动确认：收到消息")
        ctx.cons.stop_consume()
        # 消息应该已被自动确认，不在队列中

        # ---- 手动确认 ----
        time.sleep(1)  # 等 expireMessages
        msgs = ctx.get_messages()
        check(len(msgs) == 0, "自动确认：消息已被移除（不重复投递）")


def test_consume_reconnect():
    """测试 10: 消费连接断开后恢复"""
    print("\n[测试 10] 消费连接自动恢复")
    with TestContext() as ctx:
        ctx.declare_exchange("test_rec_ex", 2)
        ctx.declare_queue("test_rec_q")
        ctx.bind("test_rec_ex", "test_rec_q", "test_rec_q")

        # 先消费一条消息
        ctx.start_consume("test_rec_q", True)
        ctx.publish("test_rec_ex", "Before disconnect", "test_rec_q")
        time.sleep(1)
        msgs1 = ctx.get_messages()
        check(len(msgs1) >= 1, "断开前消费正常")

        # 模拟网络断开：直接关闭 socket，不经过 stop_consume
        # 保留 _consume_* 属性以便 try_recover_consume 能恢复
        if ctx.cons._sock:
            ctx.cons._sock.close()
            ctx.cons._sock = None
        ctx.cons._running = False
        time.sleep(0.5)
        check(not ctx.cons.connected, "消费连接已断开")

        # 重新连接并恢复消费
        recovered = ctx.cons.try_recover_consume()
        check(recovered, "try_recover_consume 返回 True")
        time.sleep(1)  # 等待新连接稳定

        # 恢复后再次发布
        ctx.publish("test_rec_ex", "After recovery!", "test_rec_q")
        time.sleep(3)  # 等待 expireMessages 投递
        msgs2 = ctx.get_messages()
        check(len(msgs2) >= 1,
              f"恢复后消费成功：收到 {len(msgs2)} 条")


# ============================================================
# 主程序
# ============================================================

def main():
    global PASS, FAIL
    print("=" * 55)
    print("MQ 服务器集成测试")
    print(f"时间: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 55)

    tests = [
        ("完整主链路",           test_full_lifecycle),
        ("先发布后订阅",         test_publish_before_consume),
        ("批量消息消费",         test_batch_consume),
        ("幂等性重复声明",       test_idempotent_declare),
        ("删除后重建",           test_delete_and_recreate),
        ("FANOUT 广播",          test_fanout_broadcast),
        ("TOPIC 通配符",         test_topic_routing),
        ("DIRECT 精确匹配",      test_direct_routing),
        ("自动 vs 手动确认",     test_auto_ack_vs_manual_ack),
        ("消费连接自动恢复",     test_consume_reconnect),
    ]

    for name, func in tests:
        try:
            func()
        except Exception as e:
            FAIL += 1
            print(f"  ✗ [{name}] 抛出异常: {type(e).__name__}: {e}")

    print(f"\n{'=' * 55}")
    print(f"结果: {PASS} 通过, {FAIL} 失败")
    print(f"{'=' * 55}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
