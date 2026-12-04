"""有结束帧的应用层协议（长度前缀帧）。

线路格式（大端）::

    uint32 length | uint8 flags | payload[length]

flags 目前只有一位：bit0 = END，表示这是本方向最后一帧。
普通 TCP 流没有“逻辑消息结束”的概念，只有半关闭 FIN；
本协议把“结束”编码成一帧而不是依赖 FIN，这正是代理需要翻译的东西。
"""
from __future__ import annotations

import asyncio
import struct

END_FLAG = 0x01
HEADER_SIZE = 5
MAX_PAYLOAD = 64 * 1024 * 1024  # 64 MiB，单帧上限，防止畸形 length 撑爆内存


class ProtocolError(Exception):
    """帧协议层面的错误基类。"""


class TruncatedFrameError(ProtocolError):
    """声明的长度没凑齐对端就关了（EOF 落在帧中间）。"""


class OversizedFrameError(ProtocolError):
    """帧长超过 MAX_PAYLOAD。"""


class MissingEndFrameError(ProtocolError):
    """对端干净 EOF，但最后一帧没有带 END 标志（协议违约）。"""


async def read_exact(reader: asyncio.StreamReader, n: int) -> bytes:
    """读满 n 字节，EOF 发生在中途时抛 TruncatedFrameError。"""
    try:
        data = await reader.readexactly(n)
    except asyncio.IncompleteReadError as exc:
        raise TruncatedFrameError(
            f"帧被截断：还想要 {n} 字节，实际只拿到 {len(exc.partial)} 字节"
        ) from exc
    return data


async def read_frame(reader: asyncio.StreamReader):
    """读一帧，返回 (payload: bytes, flags: int)。

    干净的流结束（read() 返回 b""，且恰好在帧边界）返回 None，
    由上层判断此前是否收到过 END。
    """
    header = await reader.read(HEADER_SIZE)
    if header == b"":
        return None  # 干净 EOF，帧边界上
    if len(header) < HEADER_SIZE:
        # read() 在 TCP 上一般不会给短数据，但缓冲/管道场景可能，统一按截断处理
        raise TruncatedFrameError(
            f"帧头被截断：期望 {HEADER_SIZE} 字节，实际 {len(header)} 字节"
        )
    length, flags = struct.unpack(">IB", header)
    if length > MAX_PAYLOAD:
        raise OversizedFrameError(f"帧长 {length} 超过上限 {MAX_PAYLOAD}")
    payload = await read_exact(reader, length) if length else b""
    return payload, flags


async def write_frame(writer: asyncio.StreamWriter, payload: bytes, flags: int = 0) -> None:
    writer.write(struct.pack(">IB", len(payload), flags) + payload)
    await writer.drain()


def make_payload(size: int, seed: int = 0) -> bytes:
    """确定性可校验载荷：周期 251 的字节序列，任意长度可独立复算。"""
    return bytes((seed + i) % 251 for i in range(size))


def payload_checksum(data: bytes) -> int:
    """简单 FNV-1a 校验和，用于大载荷的快速核对。"""
    h = 0xCBF29CE484222325
    for b in data:
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h
