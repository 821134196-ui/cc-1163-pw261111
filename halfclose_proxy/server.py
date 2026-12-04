"""测试对端（后端服务器），按场景表现三种行为。

* ``early``   早断：客户端的请求帧还没读完就 RST 拆掉连接（SO_LINGER=0），
              永远不发响应 END —— 用来观察“对端早断”时各方看到的错误。
* ``late``    晚回：先完整读完请求（含 END），暂停 --delay 秒后才回响应，
              模拟慢对端 / 暂时背压，验证完成帧不会被这段等待吞掉。
* ``halfread`` 只读一半：只读 --read-frac 比例的请求字节就停止读取，
              同时照常把完整响应（含 END）发出来 —— 制造 c2s 方向的持续背压，
              检验 s2c 的完成帧在隔壁方向堵住时能否照常交付。
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import socket
import struct
import time

from . import proto


def force_rst(writer: asyncio.StreamWriter) -> None:
    """打开 SO_LINGER 0 后关闭，使 TCP 发送 RST 而不是 FIN。"""
    sock: socket.socket = writer.get_extra_info("socket")
    sock.setsockopt(
        socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
    )
    writer.transport.abort()


class ServerRecorder:
    def __init__(self):
        self.events: list[tuple[float, str]] = []
        self.t0 = time.monotonic()

    def log(self, msg: str) -> None:
        self.events.append((time.monotonic() - self.t0, "[server] " + msg))


async def read_some_frames(reader: asyncio.StreamReader, rec: ServerRecorder,
                           stop_after_bytes: int | None = None):
    """读帧直到 END；stop_after_bytes 给定时，读到累计这么多数据字节即停读。

    返回 (data_bytes, frames, end_seen, error)。
    """
    data_bytes = 0
    frames = 0
    end_seen = False
    error = None
    try:
        while True:
            if stop_after_bytes is not None and data_bytes >= stop_after_bytes:
                rec.log(f"达到半读阈值 {stop_after_bytes} B，停止读取（保留窗口不还）")
                break
            frame = await proto.read_frame(reader)
            if frame is None:
                if not end_seen:
                    error = "MissingEndFrameError"
                break
            payload, flags = frame
            frames += 1
            data_bytes += len(payload)
            if flags & proto.END_FLAG:
                end_seen = True
                rec.log(f"收到请求 END，共 {frames} 帧 / {data_bytes} B")
                break
    except (proto.TruncatedFrameError, proto.OversizedFrameError) as exc:
        error = type(exc).__name__
        rec.log(f"读请求时协议错误：{error}: {exc}")
    except (ConnectionResetError, asyncio.IncompleteReadError, BrokenPipeError) as exc:
        error = type(exc).__name__
        rec.log(f"读请求时连接错误：{error}: {exc}")
    return data_bytes, frames, end_seen, error


async def handle(scenario: str, args: argparse.Namespace,
                 reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 rec: ServerRecorder) -> None:
    try:
        if scenario == "early":
            # 只尝试读一点点，然后立刻 RST，不发任何响应
            with contextlib.suppress(Exception):
                await asyncio.wait_for(reader.read(64), timeout=2.0)
            rec.log("早断场景：直接 RST，不发送响应")
            force_rst(writer)
            return

        if scenario == "late":
            data_bytes, frames, end_seen, error = await read_some_frames(reader, rec)
            if error is not None or not end_seen:
                rec.log(f"请求未正常结束（error={error}），中止")
                force_rst(writer)
                return
            rec.log(f"晚回场景：请求完整（{data_bytes} B），休眠 {args.delay}s")
            await asyncio.sleep(args.delay)

        if scenario == "halfread":
            target = max(1, int(args.req_size * args.read_frac))
            data_bytes, frames, end_seen, error = await read_some_frames(
                reader, rec, stop_after_bytes=target
            )
            rec.log(f"半读场景：只读了 {data_bytes} B / {args.req_size} B，"
                    f"end_seen={end_seen}, error={error}")
            # 故意不继续读 reader，制造并维持背压；响应照发

        # 发送响应（late / halfread 共用）
        resp = proto.make_payload(args.resp_size, seed=7)
        chunk = args.frame_size
        sent = 0
        frame_no = 0
        while sent < len(resp):
            part = resp[sent:sent + chunk]
            sent += len(part)
            frame_no += 1
            is_last = sent >= len(resp)
            await proto.write_frame(
                writer, part, proto.END_FLAG if is_last else 0
            )
            if is_last:
                rec.log(f"响应 END 已发出，共 {frame_no} 帧 / {sent} B")
            if scenario == "halfread" and frame_no == 1:
                rec.log("响应开始发送，但请求方向仍在背压中")

        if scenario == "halfread":
            # 请求方向仍处于背压中，立刻 RST：模拟“没读完就断”的对端。
            # 响应 END 刚刚已经发出，用于检验隔壁方向的完成帧会不会被这次 RST 吞掉。
            rec.log("响应已发完，请求方向仍背压，立即 RST 拆除")
            force_rst(writer)
        else:
            # late：写侧半关闭，等代理把响应读完
            with contextlib.suppress(Exception):
                writer.write_eof()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(writer.wait_closed(), timeout=3.0)
    finally:
        with contextlib.suppress(Exception):
            writer.close()


async def amain() -> None:
    ap = argparse.ArgumentParser(description="三场景测试服务器")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--scenario", choices=["early", "late", "halfread"], required=True)
    ap.add_argument("--req-size", type=int, default=4096)
    ap.add_argument("--resp-size", type=int, default=4096)
    ap.add_argument("--frame-size", type=int, default=4096)
    ap.add_argument("--delay", type=float, default=1.0, help="late 场景晚回秒数")
    ap.add_argument("--read-frac", type=float, default=0.5, help="halfread 读取比例")
    args = ap.parse_args()

    rec = ServerRecorder()

    async def on_connect(r, w):
        try:
            await handle(args.scenario, args, r, w, rec)
        finally:
            import json
            print("REPORT " + json.dumps(
                {"scenario": args.scenario, "events": rec.events},
                ensure_ascii=False), flush=True)
            server.close()

    server = await asyncio.start_server(on_connect, args.host, args.port)
    port = server.sockets[0].getsockname()[1]
    print(f"READY {port}", flush=True)
    async with server:
        await server.serve_forever()


def main() -> None:
    asyncio.run(amain())


if __name__ == "__main__":
    main()
