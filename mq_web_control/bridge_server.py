"""
bridge_server.py - Flask HTTP API 桥接服务器

将 HTTP API 请求转换为 MQ 服务器的 TCP/Protobuf 协议消息。
"""
import os
import sys
import threading

from flask import Flask, request, jsonify, render_template

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "proto"))
sys.path.insert(0, os.path.dirname(__file__))
from mq_msg_pb2 import ExchangeType
from mq_client import MqClient, MqError

app = Flask(__name__)

# MQ 客户端实例（全局单例）
mq_client = MqClient(host="127.0.0.1", port=8086)
mq_lock = threading.Lock()

# 独立的消费连接（避免服务端线程池推送导致的主连接断开）
consume_client = MqClient(host="127.0.0.1", port=8086)
consume_lock = threading.Lock()

# 消费状态
_consume_active = False
_consume_queue = ""


def get_mq() -> MqClient:
    """获取并确保 MQ 客户端已连接"""
    if not mq_client.connected:
        mq_client.connect()
    return mq_client


def get_consume_client() -> MqClient:
    """获取并确保消费客户端已连接"""
    if not consume_client.connected:
        consume_client.connect()
    return consume_client


# ==================== API 端点 ====================


@app.route("/")
def index():
    """前端页面"""
    return render_template("index.html")


@app.route("/api/status")
def api_status():
    """检查 MQ 服务器连接状态"""
    try:
        client = get_mq()
        return jsonify({"connected": mq_client.connected, "host": "127.0.0.1", "port": 8086})
    except Exception as e:
        return jsonify({"connected": False, "error": str(e)})


@app.route("/api/exchange", methods=["POST"])
def api_declare_exchange():
    """声明交换机"""
    data = request.get_json(force=True)
    name = data.get("name", "").strip()
    if not name:
        return jsonify({"ok": False, "error": "交换机名不能为空"})

    type_map = {"DIRECT": 1, "FANOUT": 2, "TOPIC": 3}
    ex_type = type_map.get(data.get("type", "FANOUT").upper(), 2)
    durable = data.get("durable", True)
    auto_delete = data.get("auto_delete", False)

    with mq_lock:
        try:
            client = get_mq()
            client.declare_exchange(name, ex_type, durable, auto_delete)
            return jsonify({"ok": True, "exchange": name})
        except MqError as e:
            return jsonify({"ok": False, "error": str(e)})
        except Exception as e:
            return jsonify({"ok": False, "error": f"操作失败: {e}"})


@app.route("/api/exchange", methods=["DELETE"])
def api_delete_exchange():
    """删除交换机"""
    name = request.args.get("name", "").strip()
    if not name:
        return jsonify({"ok": False, "error": "交换机名不能为空"})

    with mq_lock:
        try:
            client = get_mq()
            client.delete_exchange(name)
            return jsonify({"ok": True})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})


@app.route("/api/queue", methods=["POST"])
def api_declare_queue():
    """声明队列"""
    data = request.get_json(force=True)
    name = data.get("name", "").strip()
    if not name:
        return jsonify({"ok": False, "error": "队列名不能为空"})

    durable = data.get("durable", True)
    exclusive = data.get("exclusive", False)
    auto_delete = data.get("auto_delete", False)

    with mq_lock:
        try:
            client = get_mq()
            client.declare_queue(name, durable, exclusive, auto_delete)
            return jsonify({"ok": True, "queue": name})
        except MqError as e:
            return jsonify({"ok": False, "error": str(e)})
        except Exception as e:
            return jsonify({"ok": False, "error": f"操作失败: {e}"})


@app.route("/api/queue", methods=["DELETE"])
def api_delete_queue():
    """删除队列"""
    name = request.args.get("name", "").strip()
    if not name:
        return jsonify({"ok": False, "error": "队列名不能为空"})

    with mq_lock:
        try:
            client = get_mq()
            client.delete_queue(name)
            return jsonify({"ok": True})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})


@app.route("/api/bind", methods=["POST"])
def api_bind():
    """绑定队列到交换机"""
    data = request.get_json(force=True)
    exchange = data.get("exchange", "").strip()
    queue = data.get("queue", "").strip()
    key = data.get("binding_key", queue)

    if not exchange or not queue:
        return jsonify({"ok": False, "error": "交换机和队列名不能为空"})

    with mq_lock:
        try:
            client = get_mq()
            client.queue_bind(exchange, queue, key)
            return jsonify({"ok": True})
        except MqError as e:
            return jsonify({"ok": False, "error": str(e)})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})


@app.route("/api/unbind", methods=["POST"])
def api_unbind():
    """解绑"""
    data = request.get_json(force=True)
    exchange = data.get("exchange", "").strip()
    queue = data.get("queue", "").strip()

    with mq_lock:
        try:
            client = get_mq()
            client.queue_unbind(exchange, queue)
            return jsonify({"ok": True})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})


@app.route("/api/publish", methods=["POST"])
def api_publish():
    """发布消息"""
    data = request.get_json(force=True)
    exchange = data.get("exchange", "").strip()
    body = data.get("body", "").strip()
    routing_key = data.get("routing_key", "").strip()
    ttl = int(data.get("ttl", 0))

    if not exchange:
        return jsonify({"ok": False, "error": "交换机名不能为空"})

    with mq_lock:
        try:
            client = get_mq()
            msg_id = client.publish(exchange, body, routing_key, ttl)
            return jsonify({"ok": True, "message_id": msg_id})
        except MqError as e:
            return jsonify({"ok": False, "error": str(e)})
        except Exception as e:
            return jsonify({"ok": False, "error": f"发布失败: {e}"})


@app.route("/api/consume/start", methods=["POST"])
def api_consume_start():
    """开始消费"""
    global _consume_active, _consume_queue

    data = request.get_json(force=True)
    queue_name = data.get("queue_name", "").strip()
    auto_ack = data.get("auto_ack", False)

    if not queue_name:
        return jsonify({"ok": False, "error": "队列名不能为空"})

    with consume_lock:
        if _consume_active:
            return jsonify({"ok": False, "error": "已有活跃的消费会话，请先停止"})

        try:
            client = get_consume_client()
            consumer_tag = client.start_consume(queue_name, auto_ack)
            _consume_active = True
            _consume_queue = queue_name
            return jsonify({"ok": True, "consumer_tag": consumer_tag, "queue_name": queue_name})
        except MqError as e:
            return jsonify({"ok": False, "error": str(e)})
        except Exception as e:
            return jsonify({"ok": False, "error": f"开始消费失败: {e}"})


@app.route("/api/consume/messages", methods=["GET"])
def api_consume_messages():
    """获取消费到的消息（自动检测断线重连）"""
    global _consume_active, _consume_queue

    with consume_lock:
        client = get_consume_client()
        # 检测消费连接是否断开并尝试恢复
        if _consume_active and not client.try_recover_consume():
            _consume_active = False
            app.logger.warning("消费连接无法恢复")
            return jsonify({"ok": False, "error": "消费连接断开，无法恢复"})
        # 如果刚刚恢复了连接，更新状态
        if not _consume_active and client.connected:
            _consume_active = True
        msgs = client.get_consumed_messages()
    return jsonify({"ok": True, "messages": msgs})


@app.route("/api/consume/ack", methods=["POST"])
def api_consume_ack():
    """确认消息"""
    data = request.get_json(force=True)
    message_id = data.get("message_id", "").strip()
    queue_name = data.get("queue_name", "").strip()

    if not message_id or not queue_name:
        return jsonify({"ok": False, "error": "参数不完整"})

    with mq_lock:
        try:
            client = get_mq()
            client.ack(queue_name, message_id)
            return jsonify({"ok": True})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)})


@app.route("/api/consume/stop", methods=["POST"])
def api_consume_stop():
    """停止消费"""
    global _consume_active, _consume_queue

    with consume_lock:
        try:
            consume_client.stop_consume()
        except:
            pass
        _consume_active = False
        _consume_queue = ""

    return jsonify({"ok": True})


# ==================== 启动 ====================

if __name__ == "__main__":
    print("=" * 50)
    print("MQ Web 控制界面 - 桥接服务器")
    print("=" * 50)
    print(f"MQ 服务器: 127.0.0.1:8086")
    print(f"Web 界面:  http://127.0.0.1:5000")
    print()
    app.run(host="0.0.0.0", port=5000, debug=False)
