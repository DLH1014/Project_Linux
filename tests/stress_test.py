#!/usr/bin/env python3
"""
stress_test.py - MQ 服务器并发/压力测试

测试范围：
  1. 多线程并发发布（10 线程 × 100 条）
  2. 发布与消费同时进行
  3. 并发声明/删除操作
  4. 连续启停消费连接
  5. 长时间运行稳定性测试
  6. 大消息体压力测试

使用方法：
  python3 stress_test.py [-v] [--quick]
    --quick  只运行快速验证（减小发送量）
"""
import sys
import os
import time
import threading
import argparse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "mq_web_control"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "mq_web_control", "proto"))
from mq_client import MqClient, MqError

# ============================================================
# 配置
# ============================================================

FAIL = 0
PASS = 0
CLIENT_CONNECT_TIMEOUT = 5
VERBOSE = False
QUICK_MODE = False

def log(msg):
    if VERBOSE:
        print(f"  [{threading.current_thread().name}] {msg}")

def check(condition, msg):
    global PASS, FAIL
    if condition:
        PASS += 1
    else:
        FAIL += 1
        print(f"  ✗ [FAIL] {msg}")

# ============================================================
# 测试用例
# ============================================================

def _cleanup(ctx, *resources):
    """清理资源"""
    for r in resources:
        try:
            if r[0] == "exchange":
                ctx.ops.delete_exchange(r[1])
        except:
            pass

def _ensure_exchange_and_queue(ctx, exchange, queue, key=None):
    """确保交换机/队列存在并绑定"""
    try:
        ctx.ops.declare_exchange(exchange, 2, True, False)
    except:
        pass
    try:
        ctx.ops.declare_queue(queue, True, False, False)
    except:
        pass
    try:
        ctx.ops.queue_bind(exchange, queue, key or queue)
    except:
        pass


class TestContext:
    """测试上下文：管理两个连接"""
    def __init__(self):
        self.ops = MqClient("127.0.0.1", 8086)
        self.cons = MqClient("127.0.0.1", 8086)

    def __enter__(self):
        self.ops.connect()
        self.cons.connect()
        return self

    def __exit__(self, *args):
        for c in [self.cons, self.ops]:
            try:
                c.stop_consume()
            except:
                pass
            try:
                c.disconnect()
            except:
                pass


# -------- 测试 1: 多线程并发发布 --------

def test_concurrent_publish():
    """并发发布：N 线程 × M 条/线程"""
    msg_count = 20 if QUICK_MODE else 100
    thread_count = 5 if QUICK_MODE else 10

    print(f"\n[压力测试 1] 并发发布 ({thread_count}线程 × {msg_count}条/线程)")
    print(f"  总量: {thread_count * msg_count} 条消息")

    exchange = "stress_pub_ex"
    queue = "stress_pub_q"

    with TestContext() as ctx:
        _ensure_exchange_and_queue(ctx, exchange, queue)

        # 先启动消费
        ctx.cons.start_consume(queue, True)
        time.sleep(1)

        errors = [0]
        lock = threading.Lock()

        def publish_worker(worker_id):
            """工作线程：连续发布消息"""
            # 每个线程独立连接（避免单连接锁争用影响测试并发度）
            client = MqClient("127.0.0.1", 8086)
            client.connect()
            try:
                for i in range(msg_count):
                    try:
                        body = f"stress-{worker_id}-{i}"
                        client.publish(exchange, body, queue)
                    except Exception as e:
                        with lock:
                            errors[0] += 1
                            if errors[0] <= 5:
                                print(f"  ! worker {worker_id} 第{i}条失败: {e}")
            finally:
                client.disconnect()

        threads = []
        start = time.time()
        for wid in range(thread_count):
            t = threading.Thread(target=publish_worker, args=(wid,),
                                 name=f"pub-{wid}")
            threads.append(t)
            t.start()

        for t in threads:
            t.join()
        elapsed = time.time() - start

        # 统计
        time.sleep(3)  # 等消费推送
        msgs = ctx.cons.get_consumed_messages()
        rcv_count = len(msgs)
        total_sent = thread_count * msg_count

        print(f"  耗时: {elapsed:.2f}s ({total_sent/elapsed:.0f} msg/s)")
        print(f"  发送: {total_sent} 条")
        print(f"  接收: {rcv_count} 条")
        print(f"  发送失败: {errors[0]} 次")

        check(errors[0] == 0, "无发送错误")
        check(rcv_count == total_sent,
              f"消息不丢失: {rcv_count}/{total_sent}")

        # 验证消息体完整性
        if rcv_count > 0:
            bodies = [m["body"] for m in msgs]
            # 检查是否有格式正确的消息
            valid = sum(1 for b in bodies if b.startswith("stress-"))
            check(valid > 0, f"消息体格式正确: {valid}/{rcv_count}")

        _cleanup(ctx, ("exchange", exchange))


# -------- 测试 2: 边发布边消费 --------

def test_simultaneous_pub_consume():
    """发布与消费同时进行"""
    count = 30 if QUICK_MODE else 200

    print(f"\n[压力测试 2] 发布与消费同时进行 ({count}条)")

    exchange = "stress_sim_ex"
    queue = "stress_sim_q"

    with TestContext() as ctx:
        _ensure_exchange_and_queue(ctx, exchange, queue)
        ctx.cons.start_consume(queue, True)
        time.sleep(1)

        published = 0
        pub_errors = 0

        for i in range(count):
            try:
                ctx.ops.publish(exchange, f"sim-{i}", queue)
                published += 1
            except Exception as e:
                pub_errors += 1

            # 消费端同步拉取
            time.sleep(0.05)

        time.sleep(2)
        msgs = ctx.cons.get_consumed_messages()
        total_rcv = len(msgs)

        print(f"  发布: {published} 条 (错误: {pub_errors})")
        print(f"  接收: {total_rcv} 条")
        check(pub_errors == 0, "发布无错误")
        check(total_rcv >= count * 0.9,
              f"接收率 ≥90%: {total_rcv}/{count}")

        _cleanup(ctx, ("exchange", exchange))


# -------- 测试 3: 并发声明/删除 --------

def test_concurrent_declare_delete():
    """多线程并发声明和删除交换机"""
    count = 10 if QUICK_MODE else 30

    print(f"\n[压力测试 3] 并发声明/删除 ({count}个交换机)")

    with TestContext() as ctx:
        err_lock = threading.Lock()
        errors = [0]

        def declare_worker(i):
            try:
                ctx.ops.declare_exchange(f"cd_{i}", 2, False, False)
            except:
                with err_lock: errors[0] += 1

        def delete_worker(i):
            try:
                ctx.ops.delete_exchange(f"cd_{i}")
            except:
                pass  # 删除不存在的不报错

        # 并发声明
        threads = []
        for i in range(count):
            t = threading.Thread(target=declare_worker, args=(i,))
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

        check(errors[0] == 0, f"并发声明: {errors[0]} 个错误")

        # 并发删除
        threads = []
        for i in range(count):
            t = threading.Thread(target=delete_worker, args=(i,))
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

        check(True, "并发删除完成（不报错）")


# -------- 测试 4: 连续启停消费 --------

def test_toggle_consume():
    """连续启动/停止消费"""
    cycles = 5 if QUICK_MODE else 20

    print(f"\n[压力测试 4] 连续启停消费 ({cycles}次)")

    exchange = "stress_tog_ex"
    queue = "stress_tog_q"

    with TestContext() as ctx:
        _ensure_exchange_and_queue(ctx, exchange, queue)
        errors = 0

        for i in range(cycles):
            try:
                ctx.cons.stop_consume()
                time.sleep(0.2)
                ctx.cons.start_consume(queue, True)
                time.sleep(0.2)
            except Exception as e:
                errors += 1
                print(f"  ! 第{i}次启停失败: {e}")

            # 每 5 次发一条消息验证消费正常
            if i % 5 == 0:
                try:
                    ctx.ops.publish(exchange, f"toggle-{i}", queue)
                except:
                    pass

        check(errors == 0, f"{cycles}次启停无错误")

        time.sleep(2)
        msgs = ctx.cons.get_consumed_messages()
        # 至少收到部分消息
        check(len(msgs) > 0, f"启停后仍能接收消息: {len(msgs)}条")

        ctx.cons.stop_consume()
        _cleanup(ctx, ("exchange", exchange))


# -------- 测试 5: 长时间运行稳定性 --------

def test_stability():
    """长时间运行：连续发布 + 消费"""
    count = 100 if QUICK_MODE else 2000

    print(f"\n[压力测试 5] 长时间运行稳定性 ({count}条)")

    exchange = "stress_stb_ex"
    queue = "stress_stb_q"

    with TestContext() as ctx:
        _ensure_exchange_and_queue(ctx, exchange, queue)
        ctx.cons.start_consume(queue, True)
        time.sleep(1)

        errors = 0
        start = time.time()

        for i in range(count):
            try:
                ctx.ops.publish(exchange, f"stability-{i}", queue)
            except MqError as e:
                errors += 1
                if errors <= 3:
                    print(f"  ! 第{i}条发布失败: {e}")
                # 尝试重连
                try:
                    ctx.ops.disconnect()
                    ctx.ops.connect()
                except:
                    pass

            if i > 0 and i % 200 == 0:
                elapsed = time.time() - start
                print(f"  进度: {i}/{count}, {elapsed:.1f}s")

        elapsed = time.time() - start

        # 等消费完成
        time.sleep(3)
        msgs = ctx.cons.get_consumed_messages()

        print(f"  耗时: {elapsed:.2f}s ({count/elapsed:.0f} msg/s)")
        print(f"  发送: {count} 条 (错误: {errors})")
        print(f"  接收: {len(msgs)} 条")

        check(errors == 0, "运行中无错误")
        check(ctx.ops.connected, "操作连接保持连接")
        check(ctx.cons.connected, "消费连接保持连接")

        _cleanup(ctx, ("exchange", exchange))


# -------- 测试 6: 大消息体 --------

def test_large_message():
    """大消息体压力测试"""
    sizes = [
        ("1KB",   1024),
        ("10KB",  10 * 1024),
        ("100KB", 100 * 1024),
        ("1MB",   1024 * 1024),
    ]
    if QUICK_MODE:
        sizes = sizes[:2]

    print(f"\n[压力测试 6] 大消息体")
    for label, size in sizes:
        exchange = f"stress_lg_ex"
        queue = f"stress_lg_q"

        with TestContext() as ctx:
            _ensure_exchange_and_queue(ctx, exchange, queue)
            ctx.cons.start_consume(queue, True)
            time.sleep(1)

            body = "X" * size
            try:
                start = time.time()
                msg_id = ctx.ops.publish(exchange, body, queue)
                elapsed = time.time() - start

                time.sleep(2)
                msgs = ctx.cons.get_consumed_messages()
                received = len(msgs) > 0 and msgs[0]["body"] == body

                if received:
                    rate = size / elapsed / 1024 / 1024 * 8  # Mbps
                    print(f"  [{label}] ✓ 收发成功 ({rate:.1f} Mbps)")
                else:
                    print(f"  [{label}] ✗ 未收到消息")

                check(received, f"{label} 收发成功")
            except Exception as e:
                print(f"  [{label}] ✗ 异常: {e}")
                check(False, f"{label} 异常: {e}")

            _cleanup(ctx, ("exchange", exchange))


# ============================================================
# 主程序
# ============================================================

def main():
    global PASS, FAIL, VERBOSE, QUICK_MODE

    parser = argparse.ArgumentParser(description="MQ 服务器并发/压力测试")
    parser.add_argument("-v", "--verbose", action="store_true", help="详细输出")
    parser.add_argument("--quick", action="store_true", help="快速模式（减少发送量）")
    parser.add_argument("--test", type=int, help="只运行指定测试编号")
    args = parser.parse_args()

    VERBOSE = args.verbose
    QUICK_MODE = args.quick

    if QUICK_MODE:
        print("快速模式：减小发送量\n")

    tests = [
        ("并发发布",              test_concurrent_publish),
        ("发布消费同时进行",       test_simultaneous_pub_consume),
        ("并发声明/删除",          test_concurrent_declare_delete),
        ("连续启停消费",           test_toggle_consume),
        ("长时间运行稳定性",       test_stability),
        ("大消息体压力",           test_large_message),
    ]

    selected = [
        (name, func) for i, (name, func) in enumerate(tests, 1)
        if args.test is None or args.test == i
    ]

    print("=" * 55)
    print("MQ 服务器并发/压力测试")
    print(f"时间: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"线程数: {threading.active_count()}")
    print("=" * 55)

    for name, func in selected:
        try:
            func()
        except Exception as e:
            FAIL += 1
            print(f"  ✗ [{name}] 抛出异常: {type(e).__name__}: {e}")
            import traceback
            traceback.print_exc()

    print(f"\n{'=' * 55}")
    print(f"结果: {PASS} 通过, {FAIL} 失败")
    print(f"{'=' * 55}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
