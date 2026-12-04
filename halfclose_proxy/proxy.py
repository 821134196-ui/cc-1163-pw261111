"""本地双向代理：半关闭 TCP 流 <-> 带 END 结束帧的协议。

两种转发模式（同一份代码、同一个背压机制，差别只在“攒多少才转发”）：

* ``--mode buffer`` 整流缓存：一个方向上读到 END 之前，把所有帧攒在内存里，
  收到 END 后一次性向对端重放。内存峰值与消息长度同阶 O(n)。
* ``--mode stream`` 边读边转：每读到一帧立刻转发并 await drain()，
  自己手里只留“内核/对端来不及收走”的在途数据。稳态内存 O(1)，
  背压沿 read -> drain 链路自然传导。

关键正确性要求：END（完成帧）是普通数据，绝不允许因为慢读/背压被丢弃。
stream 模式下若对端写不动，最后一帧会和前面的数据一起在 drain() 处排队等待，
而不是被单独“优化”掉。
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import resource
import socket
import struct
import time
import tracemalloc

from . import proto


def force_rst(writer: asyncio.StreamWriter) -> None:
    """SO_LINGER=0 后 abort，让对端收到 RST 而不是干净 FIN。"""
    sock: socket.socket | None = writer.get_extra_info("socket")
    if sock is not None:
        with contextlib.suppress(OSError):
            sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
    writer.transport.abort()


def tune_socket_buffers(sock: socket.socket, size: int | None) -> None:
    """把收发缓冲压到 size，实验里用来在回环大缓冲环境下稳定制造背压。"""
    if not size:
        return
    for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.SOL_SOCKET, opt, size)


class DirectionStats:
    """一个方向（c2s 或 s2c）上的可观测计数。"""

    def __init__(self, name: str):
        self.name = name
        self.frames = 0
        self.data_bytes = 0
        self.end_seen = False
        # 当前“代理自己持有、尚未被对端收走”的字节（含帧头）
        self.held = 0
        self.held_peak = 0
        # drain() 累计等待时间与最长一次等待：背压是否发生过的直接证据
        self.drain_waits = 0
        self.drain_wait_total = 0.0
        self.drain_wait_max = 0.0
        self.events: list[tuple[float, str]] = []

    def log(self, t0: float, msg: str) -> None:
        self.events.append((time.monotonic() - t0, f"[{self.name}] {msg}"))

    def add_held(self, n: int) -> None:
        self.held += n
        if self.held > self.held_peak:
            self.held_peak = self.held

    def snapshot(self) -> dict:
        return {
            "frames": self.frames,
            "data_bytes": self.data_bytes,
            "end_seen": self.end_seen,
            "held_peak_bytes": self.held_peak,
            "drain_waits": self.drain_waits,
            "drain_wait_total_s": round(self.drain_wait_total, 6),
            "drain_wait_max_s": round(self.drain_wait_max, 6),
        }


async def measured_drain(writer: asyncio.StreamWriter, st: DirectionStats, t0: float) -> None:
    """带背压测量的 drain。写侧异常（RST/管道破裂）原样上抛。"""
    start = time.monotonic()
    await writer.drain()
    waited = time.monotonic() - start
    if waited > 0:
        st.drain_waits += 1
        st.drain_wait_total += waited
        st.drain_wait_max = max(st.drain_wait_max, waited)
        st.log(t0, f"drain 背压等待 {waited * 1000:.1f} ms，当前持有 {st.held} B")


async def pump(
    src: asyncio.StreamReader,
    dst: asyncio.StreamWriter,
    st: DirectionStats,
    mode: str,
    t0: float,
) -> None:
    """把一个方向的帧从 src 转发到 dst。

    正常结束：读到 END 帧并成功写入对端后返回。
    异常结束：读侧/写侧的任何异常都向上抛，由连接监管器统一处理。
    """
    buffered: list[bytes] = []  # 仅 buffer 模式使用
    while True:
        frame = await proto.read_frame(src)
        if frame is None:
            # 干净 EOF 但没见过 END：对端协议违约
            raise proto.MissingEndFrameError(
                f"{st.name}: 对端在帧边界干净关闭，但从未发送 END 帧"
            )
        payload, flags = frame
        st.frames += 1
        st.data_bytes += len(payload)
        is_end = bool(flags & proto.END_FLAG)

        # 实际要写到线路上的字节（帧头 + payload）
        wire = struct.pack(">IB", len(payload), flags) + payload

        if mode == "buffer":
            # 整消息留在代理内存里，直到 END 才重放
            buffered.append(wire)
            st.add_held(len(wire))
            st.log(t0, f"缓存帧 #{st.frames} {len(payload)} B"
                       f"{' END' if is_end else ''}，累计持有 {st.held} B")
            if is_end:
                st.end_seen = True
                dst.writelines(buffered)
                st.log(t0, f"END 到达，一次性重放 {st.held} B，等待 drain")
                await measured_drain(dst, st, t0)
                st.held = 0
                return
        else:  # stream：边读边转，完成帧和数据帧走同一条路，不特殊丢弃
            st.add_held(len(wire))
            dst.write(wire)
            tag = " END" if is_end else ""
            st.log(t0, f"转发帧 #{st.frames} {len(payload)} B{tag}，等待 drain")
            await measured_drain(dst, st, t0)
            st.held -= len(wire)
            if st.held < 0:
                st.held = 0
            if is_end:
                st.end_seen = True
                st.log(t0, "完成帧已交付对端（未被背压吞掉）")
                return


async def handle_connection(
    client_r: asyncio.StreamReader,
    client_w: asyncio.StreamWriter,
    backend_host: str,
    backend_port: int,
    mode: str,
    t0: float,
    watch_timeout: float,
    sock_buf: int | None = None,
) -> dict:
    peer = client_w.get_extra_info("peername")
    c2s = DirectionStats("c2s")
    s2c = DirectionStats("s2c")
    c2s.log(t0, f"客户端接入 {peer}，模式={mode}")

    # 后端连接也压缓冲；asyncio 没有直传 sockopt 的参数，先建裸 socket 再包装
    raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tune_socket_buffers(raw, sock_buf)
    raw.setblocking(False)
    await asyncio.get_running_loop().sock_connect(
        raw, (backend_host, backend_port)
    )
    backend_r, backend_w = await asyncio.open_connection(sock=raw)
    c2s.log(t0, f"已连接后端 {backend_host}:{backend_port}"
                f"{f'，socket 缓冲={sock_buf}B' if sock_buf else ''}")

    result: dict = {"mode": mode, "outcome": None, "errors": []}
    tasks = {
        "c2s": asyncio.create_task(
            pump(client_r, backend_w, c2s, mode, t0), name="pump-c2s"
        ),
        "s2c": asyncio.create_task(
            pump(backend_r, client_w, s2c, mode, t0), name="pump-s2c"
        ),
    }

    async def teardown(reason: str, hard: bool = False) -> None:
        c2s.log(t0, f"连接收尾（{'RST 硬拆除' if hard else '优雅半关闭'}）：{reason}")
        if hard:
            for w in (backend_w, client_w):
                with contextlib.suppress(Exception):
                    force_rst(w)
            return
        # 优雅半关闭尝试；写不动/已断就 abort
        for w, name in ((backend_w, "backend"), (client_w, "client")):
            if w.is_closing():
                continue
            with contextlib.suppress(Exception):
                w.write_eof()
            try:
                await asyncio.wait_for(w.wait_closed(), timeout=1.0)
            except Exception:
                with contextlib.suppress(Exception):
                    force_rst(w)

    watch = asyncio.create_task(asyncio.sleep(watch_timeout))
    try:
        pending = set(tasks.values()) | {watch}
        while pending:
            aws, pending = await asyncio.wait(
                pending, return_when=asyncio.FIRST_COMPLETED
            )
            for aw in aws:
                if aw is watch:
                    raise TimeoutError(f"看门狗 {watch_timeout}s 超时，强制拆除连接")
                task = aw  # type: ignore[assignment]
                name = task.get_name().replace("pump-", "")
                if task.exception() is not None:
                    exc = task.exception()
                    result["errors"].append({
                        "direction": name,
                        "type": type(exc).__name__,
                        "message": str(exc),
                    })
                    c2s.log(t0, f"方向 {name} 出错：{type(exc).__name__}: {exc}")
                    # 一个方向死掉，立刻停掉另一个泵并 RST 拆除整条连接
                    for t in tasks.values():
                        t.cancel()
                    await teardown(f"{name} 方向异常 {type(exc).__name__}", hard=True)
                    result["outcome"] = f"error:{name}:{type(exc).__name__}"
                    return result

            # 两个泵都正常完成（两端的 END 都已交付），不必再等看门狗
            if all(t.done() for t in tasks.values()):
                watch.cancel()
                result["outcome"] = "ok"
                await teardown("双向 END 均已交付，优雅半关闭")
                return result
        raise RuntimeError("unreachable")
    finally:
        watch.cancel()
        for t in tasks.values():
            if not t.done():
                t.cancel()
        for t in tasks.values():
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        for w in (backend_w, client_w):
            with contextlib.suppress(Exception):
                w.close()
        result["stats"] = {"c2s": c2s.snapshot(), "s2c": s2c.snapshot()}
        result["events"] = c2s.events + s2c.events
        result["events"].sort(key=lambda x: x[0])


async def amain() -> None:
    ap = argparse.ArgumentParser(description="半关闭流 <-> END帧 双向代理")
    ap.add_argument("--listen-host", default="127.0.0.1")
    ap.add_argument("--listen-port", type=int, default=0, help="0=由操作系统分配")
    ap.add_argument("--backend-host", default="127.0.0.1")
    ap.add_argument("--backend-port", type=int, required=True)
    ap.add_argument("--mode", choices=["buffer", "stream"], required=True)
    ap.add_argument("--watch-timeout", type=float, default=15.0)
    ap.add_argument("--sock-buf", type=int, default=0,
                    help="把两侧 socket 收发缓冲压到该字节数，0=系统默认")
    ap.add_argument("--trace-malloc", action="store_true", help="跟踪 Python 堆峰值")
    args = ap.parse_args()

    if args.trace_malloc:
        tracemalloc.start()

    t0 = time.monotonic()

    async def on_connect(r, w):
        tune_socket_buffers(w.get_extra_info("socket"), args.sock_buf or None)
        report = await handle_connection(
            r, w, args.backend_host, args.backend_port,
            args.mode, t0, args.watch_timeout, args.sock_buf or None,
        )
        # 一次性进程：处理完这一条连接就打印报告并退出
        if args.trace_malloc:
            current, peak = tracemalloc.get_traced_memory()
            report["tracemalloc_peak_bytes"] = peak
            report["tracemalloc_current_bytes"] = current
            tracemalloc.stop()
        # Linux 上 ru_maxrss 单位为 KiB；这是进程级 RSS 峰值
        report["rss_peak_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        import json
        print("REPORT " + json.dumps(report, ensure_ascii=False), flush=True)
        server.close()

    listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tune_socket_buffers(listen_sock, args.sock_buf or None)
    listen_sock.setblocking(False)
    listen_sock.bind((args.listen_host, args.listen_port))
    listen_sock.listen(16)
    server = await asyncio.start_server(on_connect, sock=listen_sock)
    sock = server.sockets[0]
    print(f"READY {sock.getsockname()[1]}", flush=True)
    async with server:
        await server.serve_forever()


def main() -> None:
    asyncio.run(amain())


if __name__ == "__main__":
    main()
