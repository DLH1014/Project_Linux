"""
mq_protocol.py - muduo ProtobufCodec 协议编解码

muduo ProtobufCodec 帧格式 (所有整数均为大端/网络字节序):
    [4B total_len 大端][4B name_len 大端][type_name\0][protobuf 数据][4B adler32 校验和 大端]
"""
import struct
import zlib
from typing import Optional, Tuple


# 协议常量
kHeaderLen = 4
kMinMessageLen = 10   # nameLen(4) + minTypeName(2) + checkSum(4)
kMaxMessageLen = 64 * 1024 * 1024  # 64MB

# protobuf 包名
PROTO_PACKAGE = "bitmq"


def encode_frame(type_name: str, proto_bytes: bytes) -> bytes:
    """编码一帧 muduo ProtobufCodec 数据

    Args:
        type_name: protobuf 消息类型全名 (例如 "bitmq.openChannelRequest")
        proto_bytes: 序列化后的 protobuf 消息数据

    Returns:
        完整的帧数据（可直接通过 TCP 发送）
    """
    # 类型名需要包含 \0 结尾
    type_name_null = type_name + "\0"
    name_bytes = type_name_null.encode("utf-8")
    name_len = len(name_bytes)

    # 构造校验和数据部分: nameLen(4B 大端) + typeName + protoData
    check_data = struct.pack(">I", name_len) + name_bytes + proto_bytes
    checksum = zlib.adler32(check_data) & 0xFFFFFFFF

    # 构造帧主体: nameLen(4B 大端) + typeName + protoData + checksum(4B 大端)
    body = check_data + struct.pack(">I", checksum)

    # 计算总长度（大端前缀）
    total_len = len(body)
    frame = struct.pack("!I", total_len) + body

    return frame


def decode_frame(data: bytes) -> Optional[Tuple[str, bytes, int]]:
    """解码一帧数据

    Args:
        data: 从 TCP 收到的数据（包含完整帧）

    Returns:
        (type_name, proto_bytes, frame_total_length) 或 None（解析失败）
    """
    if len(data) < kHeaderLen + kMinMessageLen:
        return None

    # 读取总长度（大端）
    total_len = struct.unpack("!I", data[:kHeaderLen])[0]

    if total_len < kMinMessageLen or total_len > kMaxMessageLen:
        return None

    frame_len = kHeaderLen + total_len
    if len(data) < frame_len:
        return None

    body = data[kHeaderLen:frame_len]

    # 读取 name_len（大端）
    name_len = struct.unpack(">I", body[:4])[0]

    if name_len <= 0 or name_len > total_len - 8:
        return None

    # 读取 type_name（去掉末尾的 \0）
    type_name = body[4:4 + name_len - 1].decode("utf-8")

    # 读取 protobuf 数据
    proto_len = total_len - 8 - name_len
    proto_start = 4 + name_len
    proto_bytes = body[proto_start:proto_start + proto_len]

    # 验证校验和（大端）
    stored_checksum = struct.unpack(">I", body[proto_start + proto_len:proto_start + proto_len + 4])[0]
    check_data = body[:proto_start + proto_len]
    computed_checksum = zlib.adler32(check_data) & 0xFFFFFFFF

    if computed_checksum != stored_checksum:
        return None

    return type_name, proto_bytes, frame_len


class FrameBuffer:
    """TCP 粘包处理缓冲区"""

    def __init__(self):
        self._buffer = bytearray()

    def append(self, data: bytes):
        self._buffer.extend(data)

    def try_decode(self) -> Optional[Tuple[str, bytes]]:
        """尝试从缓冲区解码一帧数据"""
        if len(self._buffer) < kHeaderLen + kMinMessageLen:
            return None

        result = decode_frame(bytes(self._buffer))
        if result is None:
            return None

        type_name, proto_bytes, frame_len = result
        # 移除已处理的帧
        self._buffer = self._buffer[frame_len:]
        return type_name, proto_bytes

    def clear(self):
        self._buffer.clear()
