"""
mq_client.py - MQ 客户端封装

管理 TCP 连接到 MQ 服务器，提供信道管理、请求-响应匹配、消费订阅功能。
"""
import socket
import threading
import uuid
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "proto"))
from mq_proto_pb2 import *
from mq_msg_pb2 import BasicProperties

from mq_protocol import encode_frame, FrameBuffer, PROTO_PACKAGE

# 消息类型名映射
TYPE_OPEN_CHANNEL = f"{PROTO_PACKAGE}.openChannelRequest"
TYPE_CLOSE_CHANNEL = f"{PROTO_PACKAGE}.closeChannelRequest"
TYPE_DECLARE_EXCHANGE = f"{PROTO_PACKAGE}.declareExchangeRequest"
TYPE_DELETE_EXCHANGE = f"{PROTO_PACKAGE}.deleteExchangeRequest"
TYPE_DECLARE_QUEUE = f"{PROTO_PACKAGE}.declareQueueRequest"
TYPE_DELETE_QUEUE = f"{PROTO_PACKAGE}.deleteQueueRequest"
TYPE_QUEUE_BIND = f"{PROTO_PACKAGE}.queueBindRequest"
TYPE_QUEUE_UNBIND = f"{PROTO_PACKAGE}.queueUnBindRequest"
TYPE_BASIC_PUBLISH = f"{PROTO_PACKAGE}.basicPublishRequest"
TYPE_BASIC_ACK = f"{PROTO_PACKAGE}.basicAckRequest"
TYPE_BASIC_CONSUME = f"{PROTO_PACKAGE}.basicConsumeRequest"
TYPE_BASIC_CANCEL = f"{PROTO_PACKAGE}.basicCancelRequest"
TYPE_BASIC_REJECT = f"{PROTO_PACKAGE}.basicRejectRequest"
TYPE_COMMON_RESPONSE = f"{PROTO_PACKAGE}.basicCommonResponse"
TYPE_CONSUME_RESPONSE = f"{PROTO_PACKAGE}.basicConsumeResponse"

# 消息类型到 protobuf 类的映射
MESSAGE_TYPE_MAP = {
    TYPE_OPEN_CHANNEL: openChannelRequest,
    TYPE_CLOSE_CHANNEL: closeChannelRequest,
    TYPE_DECLARE_EXCHANGE: declareExchangeRequest,
    TYPE_DELETE_EXCHANGE: deleteExchangeRequest,
    TYPE_DECLARE_QUEUE: declareQueueRequest,
    TYPE_DELETE_QUEUE: deleteQueueRequest,
    TYPE_QUEUE_BIND: queueBindRequest,
    TYPE_QUEUE_UNBIND: queueUnBindRequest,
    TYPE_BASIC_PUBLISH: basicPublishRequest,
    TYPE_BASIC_ACK: basicAckRequest,
    TYPE_BASIC_CONSUME: basicConsumeRequest,
    TYPE_BASIC_CANCEL: basicCancelRequest,
    TYPE_BASIC_REJECT: basicRejectRequest,
    TYPE_COMMON_RESPONSE: basicCommonResponse,
    TYPE_CONSUME_RESPONSE: basicConsumeResponse,
}


def gen_uuid():
    return str(uuid.uuid4())


class MqError(Exception):
    """MQ 操作异常"""
    pass


class MqClient:
    """MQ 客户端 - 管理连接、信道和请求-响应"""

    def __init__(self, host="127.0.0.1", port=8086):
        self._host = host
        self._port = port
        self._sock = None
        self._lock = threading.Lock()
        self._recv_thread = None
        self._running = False

        # 待响应队列: rid -> threading.Event
        self._pending = {}
        self._pending_lock = threading.Lock()

        # 消费消息缓冲区: list[dict]
        self._consumed_messages = []
        self._consume_lock = threading.Lock()

    # ---- 连接管理 ----

    def connect(self) -> bool:
        """连接到 MQ 服务器"""
        if self._sock:
            return True
        try:
            self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._sock.settimeout(5.0)
            self._sock.connect((self._host, self._port))
            self._sock.settimeout(None)  # 阻塞模式
            self._running = True
            # 启动接收线程
            self._recv_thread = threading.Thread(target=self._recv_loop, daemon=True)
            self._recv_thread.start()
            return True
        except Exception as e:
            self._sock = None
            raise MqError(f"连接 MQ 服务器失败: {e}")

    def disconnect(self):
        """断开连接"""
        self._close_default_channel()
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except:
                pass
            self._sock = None

    @property
    def connected(self) -> bool:
        return self._sock is not None and self._running

    # ---- 接收线程 ----

    def _recv_loop(self):
        """接收线程：持续读取 TCP 数据并解码分发"""
        buf = FrameBuffer()
        while self._running and self._sock:
            try:
                data = self._sock.recv(65536)
                if not data:
                    break
                buf.append(data)
                while True:
                    result = buf.try_decode()
                    if result is None:
                        break
                    type_name, proto_bytes = result
                    self._dispatch(type_name, proto_bytes)
            except Exception:
                break
        self._running = False

    def _dispatch(self, type_name: str, proto_bytes: bytes):
        """分发收到的消息"""
        msg_class = MESSAGE_TYPE_MAP.get(type_name)
        if msg_class is None:
            return

        msg = msg_class()
        msg.ParseFromString(proto_bytes)

        if type_name == TYPE_CONSUME_RESPONSE:
            self._handle_consume(msg)
        elif type_name == TYPE_COMMON_RESPONSE:
            self._handle_response(msg)

    def _handle_response(self, msg: basicCommonResponse):
        """处理通用响应 - 用 rid 唤醒对应的等待者"""
        rid = msg.rid
        with self._pending_lock:
            if rid in self._pending:
                ev, result_box = self._pending[rid]
                result_box["response"] = msg
                ev.set()

    def _handle_consume(self, msg: basicConsumeResponse):
        """处理消费推送消息 - 缓冲到队列供前端轮询"""
        with self._consume_lock:
            self._consumed_messages.append({
                "consumer_tag": msg.consumer_tag,
                "body": msg.body,
                # proto3 中 HasField 不能用于 string 等非消息字段，直接取值
                "message_id": msg.properties.id,
                "routing_key": msg.properties.routing_key,
            })

    # ---- 请求-响应 ----

    def _send_request(self, type_name: str, msg) -> basicCommonResponse:
        """发送请求并同步等待响应"""
        if not self._connected:
            raise MqError("未连接到 MQ 服务器")

        rid = msg.rid
        ev = threading.Event()
        result_box = {"response": None}

        with self._pending_lock:
            self._pending[rid] = (ev, result_box)

        try:
            frame = encode_frame(type_name, msg.SerializeToString())
            with self._lock:
                self._sock.sendall(frame)

            # 等待响应（默认 10 秒超时）
            if not ev.wait(timeout=10.0):
                raise MqError(f"请求超时 (rid={rid[:8]}...)")
            return result_box["response"]
        finally:
            with self._pending_lock:
                self._pending.pop(rid, None)

    # ---- 信道操作 ----

    def open_channel(self) -> str:
        """打开一个新的信道，返回 cid"""
        cid = gen_uuid()
        rid = gen_uuid()
        req = openChannelRequest()
        req.rid = rid
        req.cid = cid
        resp = self._send_request(TYPE_OPEN_CHANNEL, req)
        if not resp.ok:
            raise MqError("打开信道失败")
        return cid

    def close_channel(self, cid: str):
        """关闭一个信道"""
        try:
            rid = gen_uuid()
            req = closeChannelRequest()
            req.rid = rid
            req.cid = cid
            self._send_request(TYPE_CLOSE_CHANNEL, req)
        except Exception:
            pass  # 忽略关闭时的错误，避免 use-after-free 问题

    def _ensure_default_channel(self) -> str:
        """获取/创建一个默认信道（复用，避免频繁开/关导致服务器 use-after-free）"""
        if not hasattr(self, '_default_channel') or not self._default_channel:
            self._default_channel = self.open_channel()
        return self._default_channel

    def _close_default_channel(self):
        """关闭默认信道"""
        if hasattr(self, '_default_channel') and self._default_channel:
            try:
                self.close_channel(self._default_channel)
            except:
                pass
            self._default_channel = None

    # ---- 交换机操作 ----

    def declare_exchange(self, name: str, exchange_type: int = 2, durable: bool = True,
                         auto_delete: bool = False):
        """声明交换机"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = declareExchangeRequest()
        req.rid = rid
        req.cid = cid
        req.exchange_name = name
        req.exchange_type = exchange_type
        req.durable = durable
        req.auto_delete = auto_delete
        resp = self._send_request(TYPE_DECLARE_EXCHANGE, req)
        if not resp.ok:
            raise MqError(f"声明交换机失败: {name}")
        return True

    def delete_exchange(self, name: str):
        """删除交换机"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = deleteExchangeRequest()
        req.rid = rid
        req.cid = cid
        req.exchange_name = name
        self._send_request(TYPE_DELETE_EXCHANGE, req)
        return True

    # ---- 队列操作 ----

    def declare_queue(self, name: str, durable: bool = True, exclusive: bool = False,
                      auto_delete: bool = False):
        """声明队列"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = declareQueueRequest()
        req.rid = rid
        req.cid = cid
        req.queue_name = name
        req.durable = durable
        req.exclusive = exclusive
        req.auto_delete = auto_delete
        resp = self._send_request(TYPE_DECLARE_QUEUE, req)
        if not resp.ok:
            raise MqError(f"声明队列失败: {name}")
        return True

    def delete_queue(self, name: str):
        """删除队列"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = deleteQueueRequest()
        req.rid = rid
        req.cid = cid
        req.queue_name = name
        self._send_request(TYPE_DELETE_QUEUE, req)
        return True

    # ---- 绑定操作 ----

    def queue_bind(self, exchange_name: str, queue_name: str, binding_key: str):
        """绑定队列到交换机"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = queueBindRequest()
        req.rid = rid
        req.cid = cid
        req.exchange_name = exchange_name
        req.queue_name = queue_name
        req.binding_key = binding_key
        resp = self._send_request(TYPE_QUEUE_BIND, req)
        if not resp.ok:
            raise MqError(f"绑定失败: {exchange_name} -> {queue_name}")
        return True

    def queue_unbind(self, exchange_name: str, queue_name: str):
        """解除队列绑定"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = queueUnBindRequest()
        req.rid = rid
        req.cid = cid
        req.exchange_name = exchange_name
        req.queue_name = queue_name
        self._send_request(TYPE_QUEUE_UNBIND, req)
        return True

    # ---- 发布消息 ----

    def publish(self, exchange_name: str, body: str, routing_key: str = "",
                ttl: int = 0):
        """发布消息"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        msg_id = gen_uuid()
        req = basicPublishRequest()
        req.rid = rid
        req.cid = cid
        req.exchange_name = exchange_name
        req.body = body

        bp = BasicProperties()
        bp.id = msg_id
        bp.delivery_mode = 2  # DURABLE
        bp.routing_key = routing_key
        if ttl > 0:
            bp.ttl = ttl

        req.properties.CopyFrom(bp)
        self._send_request(TYPE_BASIC_PUBLISH, req)
        return msg_id

    # ---- 消费消息 ----

    def start_consume(self, queue_name: str, auto_ack: bool = False) -> str:
        """开始消费队列消息

        使用独立的长期信道，返回 consumer_tag
        """
        cid = self.open_channel()
        consumer_tag = f"web-{gen_uuid()[:8]}"

        rid = gen_uuid()
        req = basicConsumeRequest()
        req.rid = rid
        req.cid = cid
        req.consumer_tag = consumer_tag
        req.queue_name = queue_name
        req.auto_ack = auto_ack

        resp = self._send_request(TYPE_BASIC_CONSUME, req)
        if not resp.ok:
            self.close_channel(cid)
            raise MqError(f"开始消费失败: {queue_name}")

        # 保存消费信道信息
        self._consume_channel = cid
        self._consume_tag = consumer_tag
        # 保存消费参数，用于断线重连
        self._consume_queue_name = queue_name
        self._consume_auto_ack = auto_ack
        return consumer_tag

    def try_recover_consume(self) -> bool:
        """检测消费连接是否断开，若断开则重连并重启消费

        Returns:
            True 表示消费正常（已连接或已恢复），False 表示无法恢复
        """
        if self.connected:
            return True
        if not hasattr(self, '_consume_tag') or not self._consume_tag:
            return False

        queue_name = getattr(self, '_consume_queue_name', '')
        auto_ack = getattr(self, '_consume_auto_ack', False)
        if not queue_name:
            return False

        try:
            self._running = False
            if self._sock:
                try:
                    self._sock.close()
                except:
                    pass
                self._sock = None
            self.connect()
            self.start_consume(queue_name, auto_ack)
            return True
        except Exception:
            return False

    def stop_consume(self):
        """停止消费"""
        if hasattr(self, '_consume_channel') and self._consume_channel:
            cid = self._consume_channel
            tag = getattr(self, '_consume_tag', '')
            try:
                rid = gen_uuid()
                req = basicCancelRequest()
                req.rid = rid
                req.cid = cid
                req.consumer_tag = tag
                req.queue_name = ""
                self._send_request(TYPE_BASIC_CANCEL, req)
            except:
                pass
            try:
                self.close_channel(cid)
            except:
                pass
            self._consume_channel = None
            self._consume_tag = None

    def get_consumed_messages(self) -> list:
        """获取并清空已消费消息缓冲区"""
        with self._consume_lock:
            msgs = self._consumed_messages.copy()
            self._consumed_messages.clear()
            return msgs

    # ---- ACK ----

    def ack(self, queue_name: str, message_id: str):
        """确认消息"""
        cid = self._ensure_default_channel()
        rid = gen_uuid()
        req = basicAckRequest()
        req.rid = rid
        req.cid = cid
        req.queue_name = queue_name
        req.message_id = message_id
        self._send_request(TYPE_BASIC_ACK, req)
        return True

    # ---- 便捷属性 ----

    @property
    def _connected(self):
        return self._sock is not None and self._running
