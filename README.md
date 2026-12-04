# 半关闭流 ↔ 结束帧协议 双向代理

客户端把请求写完就 `write_eof()` 关闭发送端，但读端仍在等服务器的最后一帧。
本项目实现一个本地双向代理，在**可半关闭的 TCP 流**与**有 END 结束帧的应用协议**
之间做翻译转发，并通过三组故障场景验证：慢读 / 暂时背压不会吞掉完成帧。

## 协议

```
uint32 长度（大端） | uint8 标志 | payload[长度]
```

标志 bit0 = END：本方向最后一帧。干净 EOF 但没见过 END 属于协议违约
（`MissingEndFrameError`）；EOF 落在帧中间是 `TruncatedFrameError`。

## 模块

| 文件 | 职责 |
|---|---|
| `proto.py` | 帧编解码、确定性载荷与校验、协议异常 |
| `proxy.py` | 双向代理。`--mode buffer` 整流缓存 / `--mode stream` 边读边转；`--sock-buf` 压 socket 缓冲制造背压；`--trace-malloc` 测 Python 堆 |
| `server.py` | 测试对端：`early`（读一点就 RST）、`late`（读完等 `--delay` 再回）、`halfread`（只读 `--read-frac` 比例，响应照发后立即 RST） |
| `client.py` | 半关闭客户端：发送任务写完请求即 EOF，接收任务独立等 END |
| `experiment.py` | 编排 10 组实验（阶段 A 语义 6 组 + 阶段 B 内存 4 组），落盘每组 JSON |
| `report.py` | 汇总 `all_runs.json` 生成 `results/RESULTS.md` |

## 运行

```bash
# 全部实验（约 10 秒），结果写入 results/
PYTHONPATH=/workspace python3 -P -m halfclose_proxy.experiment

# 生成 Markdown 报告
PYTHONPATH=/workspace python3 -P -m halfclose_proxy.report

# 手工单角色调试（端口由 READY 行输出，0 = 操作系统分配）
python3 -P -m halfclose_proxy.server --scenario halfread --req-size 2097152
python3 -P -m halfclose_proxy.proxy --backend-port <port> --mode stream --sock-buf 16384
python3 -P -m halfclose_proxy.client --port <proxy_port> --req-size 2097152
```

## 设计要点

1. **END 是数据不是信号**：stream 模式下完成帧与普通帧走同一条
   `write -> drain` 路径，写阻塞时它在队列里等待，代码里没有任何丢弃它的分支。
2. **背压靠 `drain()` 自然传导**：每个方向统计 held 字节与 drain 等待时长，
   是背压是否真实发生的直接证据。
3. **错误拆除发 RST**：异常路径用 `SO_LINGER=0 + abort()`，
   避免“后端已经 RST，前端却读到干净 FIN”的语义错位。
4. **看门狗**：任一泵异常即取消另一个泵并拆除，防止半关闭场景下半连接悬挂。
