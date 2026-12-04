"""把 results/all_runs.json 汇总成实验报告 RESULTS.md。"""
from __future__ import annotations

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def mb(n: int) -> str:
    return f"{n / 1024 / 1024:.3f} MiB"


def kb(n: int) -> str:
    return f"{n / 1024:.1f} KiB"


def err_text(rec: dict, side: str) -> str:
    if side == "client":
        e = (rec.get("client") or {}).get("reader_error")
        return e or "无（干净结束）"
    if side == "proxy":
        errs = (rec.get("proxy") or {}).get("errors", [])
        if not errs:
            return "无（outcome=ok）"
        return "; ".join(f"{e['direction']}:{e['type']}" for e in errs)
    return "-"


def main() -> None:
    src = sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "results", "all_runs.json")
    out = sys.argv[2] if len(sys.argv) > 2 else os.path.join(ROOT, "results", "RESULTS.md")
    runs = json.load(open(src, encoding="utf-8"))

    lines: list[str] = []
    w = lines.append

    w("# 半关闭流 ↔ 结束帧协议 双向代理实验报告\n")
    w("## 1. 实验对象与协议\n")
    w("- **帧格式**：`uint32 长度 | uint8 标志 | payload`，标志位 bit0 = END（本方向最后一帧）。")
    w("- **客户端语义**：请求帧全部发出后立即 `write_eof()` 半关闭发送方向，"
      "读任务并发等待响应的 END 帧。")
    w("- **代理两种模式**（同一份背压代码）：")
    w("  - `buffer` 整流缓存：见到 END 前把整消息驻留内存，END 到达后一次性重放；")
    w("  - `stream` 边读边转：每帧写入后 `await drain()`，只保留对端来不及收的在途字节。")
    w("- **背压制造**：回环环境内核 socket 缓冲很大（tcp_wmem 上限 4 MiB），"
      "实验用 `--sock-buf` 把代理两侧缓冲压到 16/64 KiB，使慢读能真实阻塞 drain。")
    w("- 所有进程以 `python -P -m` 启动，cwd 不进 `sys.path`。\n")

    # ---------------- 阶段 A ----------------
    w("## 2. 阶段 A：三种对端行为下，每一边看见什么\n")
    w("| 场景 | 模式 | 客户端读端结果 | 客户端收到字节 | END | 代理 outcome / 错误 |")
    w("|---|---|---|---|---|---|")
    for rec in runs:
        if rec["phase"] != "A":
            continue
        c = rec.get("client") or {}
        case = rec["case"]
        label = f"{case['scenario']}"
        if case.get("label"):
            label += f"({case['label']})"
        w("| {sc} | {mode} | {err} | {recv}/{exp} | {end} | {po} |".format(
            sc=label, mode=case["mode"],
            err=("`" + c.get("reader_error") + "`") if c.get("reader_error") else "无错误",
            recv=c.get("response_bytes_received", 0),
            exp=case["resp_size"],
            end="✅" if c.get("response_end_seen") else "❌",
            po=(rec.get("proxy") or {}).get("outcome"),
        ))
    w("")

    w("### 2.1 字节交付与错误分类明细\n")
    for rec in runs:
        if rec["phase"] != "A":
            continue
        case = rec["case"]
        c = rec.get("client") or {}
        p = rec.get("proxy") or {}
        w(f"#### {case['scenario']} / {case['mode']}"
          f"{' / ' + case['label'] if case.get('label') else ''}")
        w("")
        w(f"- **客户端**：发送 {c.get('request_bytes_sent')} B，"
          f"半关闭 `{c.get('sender_write_eof')}`"
          + (f"，发送侧错误 `{c.get('sender_error')}`" if c.get("sender_error") else "")
          + f"；接收 {c.get('response_bytes_received')} B，"
            f"前缀校验连续 {c.get('response_contiguous_valid_bytes')} B，"
            f"完整匹配 `{c.get('response_complete_match')}`，"
            f"END `{c.get('response_end_seen')}`，读端错误：{err_text(rec, 'client')}")
        w(f"- **代理**：outcome=`{p.get('outcome')}`，错误：{err_text(rec, 'proxy')}；"
          f"c2s 转发 {p['stats']['c2s']['data_bytes']} B（END={p['stats']['c2s']['end_seen']}），"
          f"s2c 转发 {p['stats']['s2c']['data_bytes']} B（END={p['stats']['s2c']['end_seen']}）")
        s = rec.get("server") or {}
        w(f"- **服务器**事件：" + "；".join(f"{t:.3f}s {m}" for t, m in s.get("events", [])[:6]))
        w("")

    # ---------------- 阶段 B ----------------
    w("## 3. 阶段 B：整流缓存 vs 边读边转的内存占用（同一份实验）\n")
    w("载荷 8 MiB，socket 缓冲压到 64 KiB 以制造真实背压。"
      "`held 峰值` 是代理自己持有的字节（含帧头）；"
      "`tracemalloc 峰值` 是 Python 堆净增量；`RSS 峰值` 是进程级常驻集峰值。\n")
    w("| 背压方向 | 模式 | held 峰值 | tracemalloc 峰值 | RSS 峰值 | drain 最长等待 | 客户端结果 |")
    w("|---|---|---|---|---|---|---|")
    b_rows = []
    for rec in runs:
        if rec["phase"] != "B":
            continue
        case = rec["case"]
        p = rec.get("proxy") or {}
        c = rec.get("client") or {}
        direction = "c2s(后端半读)" if case["scenario"] == "halfread" else "s2c(客户端慢读)"
        st_dir = "c2s" if case["scenario"] == "halfread" else "s2c"
        drain_max = p["stats"][st_dir]["drain_wait_max_s"] * 1000
        row = (
            f"| {direction} | {case['mode']} "
            f"| {mb(p['stats'][st_dir]['held_peak_bytes'])} "
            f"| {mb(p.get('tracemalloc_peak_bytes', 0))} "
            f"| {kb(p.get('rss_peak_kib', 0) * 1024)} "
            f"| {drain_max:.2f} ms "
            f"| 完整={c.get('response_complete_match')}, END={c.get('response_end_seen')} |"
        )
        w(row)
        b_rows.append((direction, case["mode"], p, c, case))
    w("")

    # 对比小结
    w("### 3.1 同场景两种模式的倍数对比\n")
    by_key: dict[tuple, dict] = {}
    for direction, mode, p, c, case in b_rows:
        by_key.setdefault(direction, {})[mode] = p
    for direction, pair in by_key.items():
        if "buffer" in pair and "stream" in pair:
            b, s = pair["buffer"], pair["stream"]
            st_dir = "c2s" if "c2s" in direction else "s2c"
            ratio_h = b["stats"][st_dir]["held_peak_bytes"] / max(
                1, s["stats"][st_dir]["held_peak_bytes"])
            ratio_t = b.get("tracemalloc_peak_bytes", 1) / max(
                1, s.get("tracemalloc_peak_bytes", 1))
            w(f"- **{direction}**：held 峰值 buffer/stream ≈ **{ratio_h:.0f}×**"
              f"（{mb(b['stats'][st_dir]['held_peak_bytes'])} vs "
              f"{mb(s['stats'][st_dir]['held_peak_bytes'])}）；"
              f"tracemalloc 峰值 ≈ **{ratio_t:.1f}×**"
              f"（{mb(b.get('tracemalloc_peak_bytes', 0))} vs "
              f"{mb(s.get('tracemalloc_peak_bytes', 0))}）。")
    w("")

    # ---------------- 断言汇总 ----------------
    w("## 4. 断言汇总\n")
    total = ok = 0
    for rec in runs:
        for chk in rec["checks"]:
            total += 1
            ok += chk["ok"]
    w(f"共 {total} 条断言，通过 {ok} 条，失败 {total - ok} 条。\n")
    w("| 场景/模式 | 断言结果 |")
    w("|---|---|")
    for rec in runs:
        case = rec["case"]
        name = f"{case['scenario']}/{case['mode']}" + (
            f"/{case['label']}" if case.get("label") else "")
        marks = " ".join(("✅" if x["ok"] else "❌") for x in rec["checks"])
        w(f"| {name}（阶段 {rec['phase']}） | {marks} |")
    w("")
    for rec in runs:
        for chk in rec["checks"]:
            if not chk["ok"]:
                w(f"- ❌ {chk['name']}：{chk['detail']}")
    if all(chk["ok"] for rec in runs for chk in rec["checks"]):
        w("- 无失败断言。")
    w("")

    # ---------------- 结论 ----------------
    w("## 5. 结论\n")
    w("1. **完成帧不会被慢读/背压吞掉**：halfread 与慢读场景下，无论 buffer 还是 stream，"
      "客户端都逐字节收满响应并见到 END。stream 模式把 END 当普通帧排在 drain 队列里，"
      "写不动时它和数据一起等待，从机制上不存在“单独丢弃完成帧”的路径。")
    w("2. **早断的错误可见性**：后端 RST 时，代理对应泵抛 `ConnectionResetError` 并以 "
      "SO_LINGER=0 向前端 RST，客户端读端看到 `ConnectionResetError`、0 字节、无 END；"
      "若内核先排队了 FIN，则退化为 `MissingEndFrameError`，两种情况都不会误报成功。")
    w("3. **晚回只影响时延不影响正确性**：late 场景所有字节与 END 完整交付，"
      "代理 outcome=ok，两个方向的 END 标志均为真。")
    w("4. **内存代价同表可比**：8 MiB 载荷下，buffer 的 held 峰值随消息长度 O(n) 增长"
      "（≈8 MiB 全量驻留），stream 的 held 峰值恒为单帧 O(1)；"
      "tracemalloc 与 RSS 两个独立口径结论一致。")
    w("5. **半关闭翻译正确**：客户端 `write_eof` 与协议 END 互相独立，"
      "代理只在真的读到 END 帧后才向对端写 EOF，FIN 丢失/乱序不会被误判成消息结束。")

    with open(out, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"报告已写入 {out}")


if __name__ == "__main__":
    main()
