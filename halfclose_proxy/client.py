"""客户端：把请求写完就半关闭发送端（write_eof），读端继续等服务器的最后一帧。

发送任务和接收任务并发跑（全双工），分别记录各自看到的结果：
* 发送端关心：请求是否全部发出、write_eof 是否成功、之后写侧有没有收到 RST；
* 接收端关心：拿到多少连续字节、是否见到 END、报了什么错。
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import time

from . import proto


async def sender(writer: asyncio.StreamWriter, req: bytes, frame_size: int,
                 rec: dict, t0: float) -> None:
    try:
        sent = 0
        frame_no = 0
        while sent < len(req):
            part = req[sent:sent + frame_size]
            sent += len(part)
            frame_no += 1
            last = sent >= len(req)
            await proto.write_frame(
                writer, part, proto.END_FLAG if last else 0
            )
        rec["request_frames"] = frame_no
        rec["request_bytes_sent"] = sent
        rec["sender_eof_at_s"] = round(time.monotonic() - t0, 6)
        # 核心动作：请求写完立刻半关闭本端发送方向，读方向不受影响
        writer.write_eof()
        rec["sender_write_eof"] = "ok"
    except Exception as exc:  # 包括 RST / BrokenPipeError
        rec["sender_write_eof"] = "not-called"
        rec["sender_error"] = {"type": type(exc).__name__, "message": str(exc)}


async def read_response(reader: asyncio.StreamReader, expected_size: int,
                        read_delay: float, rec: dict, t0: float) -> None:
    data = bytearray()
    frames = 0
    end_seen = False
    error = None
    contiguous_valid = 0
    try:
        while True:
            frame = await proto.read_frame(reader)
            if frame is None:
                if not end_seen:
                    error = "MissingEndFrameError(干净EOF但无END帧)"
                break
            payload, flags = frame
            frames += 1
            data.extend(payload)
            if flags & proto.END_FLAG:
                end_seen = True
                rec["end_at_s"] = round(time.monotonic() - t0, 6)
                break
            if read_delay:
                # 慢读：故意不还接收窗口，制造 s2c 方向背压
                await asyncio.sleep(read_delay)
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    finally:
        # 核对已交付字节：先算前缀校验通过的连续长度，再给整体结论
        expected = proto.make_payload(expected_size, seed=7)
        n_valid = 0
        for i, b in enumerate(data):
            if i < len(expected) and b == expected[i]:
                n_valid += 1
            else:
                break
        contiguous_valid = n_valid
        rec.update({
            "response_frames": frames,
            "response_bytes_received": len(data),
            "response_contiguous_valid_bytes": contiguous_valid,
            "response_end_seen": end_seen,
            "response_complete_match": bytes(data) == expected,
            "reader_error": error,
            "reader_finished_at_s": round(time.monotonic() - t0, 6),
        })


async def amain() -> None:
    ap = argparse.ArgumentParser(description="半关闭客户端")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--req-size", type=int, default=4096)
    ap.add_argument("--resp-size", type=int, default=4096)
    ap.add_argument("--frame-size", type=int, default=4096)
    ap.add_argument("--read-delay", type=float, default=0.0,
                    help="每读完一帧响应后 sleep 的秒数，用于模拟慢读背压")
    ap.add_argument("--timeout", type=float, default=20.0)
    args = ap.parse_args()

    t0 = time.monotonic()
    rec: dict = {"args": vars(args)}
    stream_reader, writer = await asyncio.open_connection(args.host, args.port)
    rec["connected_at_s"] = round(time.monotonic() - t0, 6)

    req = proto.make_payload(args.req_size, seed=1)
    t_send = asyncio.create_task(sender(writer, req, args.frame_size, rec, t0))
    t_read = asyncio.create_task(
        read_response(stream_reader, args.resp_size, args.read_delay, rec, t0)
    )

    try:
        await asyncio.wait_for(
            asyncio.gather(t_send, t_read, return_exceptions=True),
            timeout=args.timeout,
        )
    except asyncio.TimeoutError:
        rec["fatal"] = f"客户端整体超时 {args.timeout}s"
        for t in (t_send, t_read):
            t.cancel()
    finally:
        with contextlib.suppress(Exception):
            writer.close()
        print("REPORT " + json.dumps(rec, ensure_ascii=False), flush=True)


def main() -> None:
    asyncio.run(amain())


if __name__ == "__main__":
    main()
