"""实验编排器：拉起 服务器 -> 代理 -> 客户端，跑完所有场景并汇总。

阶段 A（功能/语义，小载荷）：
  early / late / halfread × buffer / stream 共 6 组，记录每一边看见的错误、
  交付到第几字节、END 是否送达。
阶段 B（内存，大载荷 + 背压）：
  halfread（c2s 背压）与 late+慢读客户端（s2c 背压）× buffer / stream 共 4 组，
  同时给出整流缓存与边读边转的 held 峰值、tracemalloc 峰值与进程 RSS 峰值。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from dataclasses import dataclass, field

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@dataclass
class Role:
    name: str
    proc: asyncio.subprocess.Process
    port: int
    stdout_lines: list[str] = field(default_factory=list)
    stderr_text: str = ""


def _env(trace: bool) -> dict:
    env = dict(os.environ)
    env["PYTHONPATH"] = ROOT + os.pathsep + env.get("PYTHONPATH", "")
    if trace:
        env["PYTHONTRACEMALLOC"] = "1"
    return env


async def launch(name: str, module_args: list[str], trace: bool = False) -> Role:
    # -P：不把 cwd 隐式塞进 sys.path（防 planted module），但保留显式 PYTHONPATH
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-P", "-m", *module_args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=ROOT,
        env=_env(trace),
        limit=16 * 1024 * 1024,  # REPORT 单行可能很大（大载荷的事件列表）
    )
    # 等 READY <port>
    assert proc.stdout is not None
    line = (await proc.stdout.readline()).decode().strip()
    if not line.startswith("READY"):
        err = await proc.stderr.read()
        raise RuntimeError(f"{name} 未就绪: {line!r}\n{err.decode(errors='replace')}")
    port = int(line.split()[1])
    return Role(name=name, proc=proc, port=port)


async def drain_role(role: Role, timeout: float) -> None:
    async def _read_stdout():
        assert role.proc.stdout is not None
        while True:
            line = await role.proc.stdout.readline()
            if not line:
                return
            role.stdout_lines.append(line.decode().rstrip())

    try:
        await asyncio.wait_for(_read_stdout(), timeout=timeout)
    except asyncio.TimeoutError:
        role.proc.kill()
    role.stderr_text = (await role.proc.stderr.read()).decode(errors="replace")
    await role.proc.wait()


def extract_report(role: Role) -> dict | None:
    for line in role.stdout_lines:
        if line.startswith("REPORT "):
            return json.loads(line[len("REPORT "):])
    return None


async def run_case(case: dict, out_dir: str) -> dict:
    t0 = time.monotonic()
    trace = case.get("trace", False)
    server_args = ["halfclose_proxy.server",
                   "--scenario", case["scenario"],
                   "--req-size", str(case["req_size"]),
                   "--resp-size", str(case["resp_size"]),
                   "--frame-size", str(case["frame_size"]),
                   "--delay", str(case.get("delay", 1.0)),
                   "--read-frac", str(case.get("read_frac", 0.5))]
    server = await launch("server", server_args)

    proxy_args = ["halfclose_proxy.proxy",
                  "--backend-port", str(server.port),
                  "--mode", case["mode"],
                  "--watch-timeout", "20"]
    if case.get("sock_buf"):
        proxy_args += ["--sock-buf", str(case["sock_buf"])]
    if trace:
        proxy_args.append("--trace-malloc")
    proxy = await launch("proxy", proxy_args, trace=trace)

    client_args = ["halfclose_proxy.client",
                   "--port", str(proxy.port),
                   "--req-size", str(case["req_size"]),
                   "--resp-size", str(case["resp_size"]),
                   "--frame-size", str(case["frame_size"]),
                   "--read-delay", str(case.get("client_read_delay", 0.0)),
                   "--timeout", "25"]
    client_proc = await asyncio.create_subprocess_exec(
        sys.executable, "-P", "-m", *client_args,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        cwd=ROOT, env=_env(False), limit=16 * 1024 * 1024,
    )

    await asyncio.wait_for(client_proc.wait(), timeout=40)
    client_out, client_err = await client_proc.communicate()
    await drain_role(proxy, 15)
    await drain_role(server, 15)

    client_report = None
    for line in client_out.decode().splitlines():
        if line.startswith("REPORT "):
            client_report = json.loads(line[len("REPORT "):])

    record = {
        "case": case,
        "wall_s": round(time.monotonic() - t0, 3),
        "exit_codes": {
            "client": client_proc.returncode,
            "proxy": proxy.proc.returncode,
            "server": server.proc.returncode,
        },
        "client": client_report,
        "proxy": extract_report(proxy),
        "server": extract_report(server),
        "stderr": {
            "client": client_err.decode(errors="replace")[-2000:],
            "proxy": proxy.stderr_text[-2000:],
            "server": server.stderr_text[-2000:],
        },
    }
    tag = f"{case['scenario']}-{case['mode']}" + (
        f"-{case['label']}" if case.get("label") else "")
    with open(os.path.join(out_dir, f"{tag}.json"), "w", encoding="utf-8") as f:
        json.dump(record, f, ensure_ascii=False, indent=2)
    return record


# ---------- 断言：每一边“应该”看见什么 ----------

def evaluate(rec: dict) -> list[dict]:
    checks: list[dict] = []

    def chk(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    c = rec["client"] or {}
    p = rec["proxy"] or {}
    s = rec["server"] or {}
    scenario = rec["case"]["scenario"]
    resp_size = rec["case"]["resp_size"]

    if scenario == "early":
        # 代理异常拆除会发 RST；若内核已排队 FIN，客户端则读到“干净 EOF 但无 END”
        chk("客户端-读端见到连接错误或缺END的提前关闭",
            c.get("reader_error") is not None,
            f"reader_error={c.get('reader_error')!r}")
        chk("客户端-未误报完成帧",
            c.get("response_end_seen") is False,
            f"end_seen={c.get('response_end_seen')}")
        chk("客户端-交付字节为0或仅前缀且无完整匹配",
            not c.get("response_complete_match", False)
            and c.get("response_bytes_received", 0) < resp_size,
            f"recv={c.get('response_bytes_received')}/{resp_size}")
        chk("代理-至少一个泵报告错误",
            len(p.get("errors", [])) >= 1,
            f"errors={p.get('errors')}")
        chk("代理-outcome 为 error",
            str(p.get("outcome", "")).startswith("error:"),
            f"outcome={p.get('outcome')}")

    elif scenario == "late":
        chk("客户端-完整收到响应且逐字节匹配",
            c.get("response_complete_match") is True,
            f"recv={c.get('response_bytes_received')}, "
            f"valid={c.get('response_contiguous_valid_bytes')}")
        chk("客户端-见到 END 完成帧",
            c.get("response_end_seen") is True,
            f"end_seen={c.get('response_end_seen')}")
        chk("客户端-读端无错误",
            c.get("reader_error") is None,
            f"reader_error={c.get('reader_error')!r}")
        chk("客户端-请求半关闭成功",
            c.get("sender_write_eof") == "ok",
            f"eof={c.get('sender_write_eof')}, sender_err={c.get('sender_error')}")
        chk("代理-双向正常结束",
            p.get("outcome") == "ok", f"outcome={p.get('outcome')}")
        chk("代理-两个方向都见到 END",
            p["stats"]["c2s"]["end_seen"] and p["stats"]["s2c"]["end_seen"],
            f"stats={p.get('stats')}")
        chk("代理-交付字节数等于响应大小",
            p["stats"]["s2c"]["data_bytes"] == resp_size,
            f"s2c_bytes={p['stats']['s2c']['data_bytes']}/{resp_size}")

    elif scenario == "halfread":
        chk("客户端-完整收到响应且逐字节匹配（背压未吞完成帧）",
            c.get("response_complete_match") is True,
            f"recv={c.get('response_bytes_received')}, "
            f"valid={c.get('response_contiguous_valid_bytes')}, "
            f"reader_error={c.get('reader_error')!r}")
        chk("客户端-见到响应 END",
            c.get("response_end_seen") is True,
            f"end_seen={c.get('response_end_seen')}")
        chk("代理-s2c 方向 END 已送达且字节齐全",
            p["stats"]["s2c"]["end_seen"]
            and p["stats"]["s2c"]["data_bytes"] == resp_size,
            f"s2c={p['stats']['s2c']}")
        # 后端只读一半就 RST：
        #  - stream：代理正卡在向后端 drain，直接吃到 RST
        #  - buffer：全量已进代理内存，RST 只打断“代理->后端”这跳，
        #    客户端侧仍完整；此时代理 outcome=ok 也是正确语义（数据已与对端解耦）
        c2s_errs = [e for e in p.get("errors", []) if e["direction"] == "c2s"]
        if rec["case"]["mode"] == "stream":
            chk("代理[stream]-c2s 在背压中撞上后端 RST",
                len(c2s_errs) >= 1
                and any(e["type"] in (
                    "ConnectionResetError", "TruncatedFrameError",
                    "MissingEndFrameError", "BrokenPipeError") for e in c2s_errs),
                f"errors={p.get('errors')}")
        else:
            # buffer：8MiB 全量进代理内存后，后端 RST 能否被吸收取决于刷写竞速，
            # outcome 可能是 ok（RST 前已刷完）或 error:c2s（RST 先到）；
            # 本质属性是：请求全量曾驻留代理、客户端侧响应不受影响。
            chk("代理[buffer]-请求全量驻留且客户端交付不受后端 RST 影响",
                p["stats"]["c2s"]["data_bytes"] == rec["case"]["req_size"]
                and p["stats"]["c2s"]["held_peak_bytes"] >= rec["case"]["req_size"]
                and c.get("response_complete_match") is True
                and (p.get("outcome") == "ok"
                     or any(e["direction"] == "c2s" for e in p.get("errors", []))),
                f"outcome={p.get('outcome')}, c2s={p['stats']['c2s']}")
        chk("代理-观测到背压（drain 等待或缓存堆积）",
            p["stats"]["c2s"]["drain_wait_max_s"] > 0
            or p["stats"]["c2s"]["held_peak_bytes"] > 64 * 1024,
            f"c2s_drain={p['stats']['c2s']}")
    return checks


PHASE_A = [
    dict(scenario="early", mode="buffer", req_size=32 * 1024,
         resp_size=16 * 1024, frame_size=4096),
    dict(scenario="early", mode="stream", req_size=32 * 1024,
         resp_size=16 * 1024, frame_size=4096),
    dict(scenario="late", mode="buffer", req_size=32 * 1024,
         resp_size=16 * 1024, frame_size=4096, delay=0.8),
    dict(scenario="late", mode="stream", req_size=32 * 1024,
         resp_size=16 * 1024, frame_size=4096, delay=0.8,
         client_read_delay=0.02, label="slowread"),
    dict(scenario="halfread", mode="buffer", req_size=2 * 1024 * 1024,
         resp_size=16 * 1024, frame_size=4096, read_frac=0.5,
         sock_buf=16384),
    dict(scenario="halfread", mode="stream", req_size=2 * 1024 * 1024,
         resp_size=16 * 1024, frame_size=4096, read_frac=0.5,
         sock_buf=16384),
]

BIG = 8 * 1024 * 1024  # 8 MiB

PHASE_B = [
    # c2s 背压：后端只读一半；小 socket 缓冲让背压真实发生
    dict(scenario="halfread", mode="buffer", req_size=BIG,
         resp_size=64 * 1024, frame_size=64 * 1024,
         read_frac=0.5, sock_buf=64 * 1024,
         trace=True, label="mem"),
    dict(scenario="halfread", mode="stream", req_size=BIG,
         resp_size=64 * 1024, frame_size=64 * 1024,
         read_frac=0.5, sock_buf=64 * 1024,
         trace=True, label="mem"),
    # s2c 背压：客户端慢读；小 socket 缓冲让响应通道真实阻塞
    dict(scenario="late", mode="buffer", req_size=64 * 1024,
         resp_size=BIG, frame_size=64 * 1024, delay=0.3,
         client_read_delay=0.002, sock_buf=64 * 1024,
         trace=True, label="mem-slowread"),
    dict(scenario="late", mode="stream", req_size=64 * 1024,
         resp_size=BIG, frame_size=64 * 1024, delay=0.3,
         client_read_delay=0.002, sock_buf=64 * 1024,
         trace=True, label="mem-slowread"),
]


async def amain() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(ROOT, "results"))
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    all_records: list[dict] = []
    for phase, cases in (("A", PHASE_A), ("B", PHASE_B)):
        for case in cases:
            print(f"[run] phase {phase}: {case['scenario']}/{case['mode']}"
                  f"{('/' + case['label']) if case.get('label') else ''}", flush=True)
            rec = await run_case(case, args.out)
            rec["phase"] = phase
            rec["checks"] = evaluate(rec)
            all_records.append(rec)
            n_ok = sum(1 for c in rec["checks"] if c["ok"])
            print(f"       checks {n_ok}/{len(rec['checks'])} passed", flush=True)

    with open(os.path.join(args.out, "all_runs.json"), "w", encoding="utf-8") as f:
        json.dump(all_records, f, ensure_ascii=False, indent=2)
    print(f"[done] 明细已写入 {args.out}/", flush=True)


def main() -> None:
    asyncio.run(amain())


if __name__ == "__main__":
    main()
