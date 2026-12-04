# 半关闭流 ↔ 结束帧协议 双向代理实验报告

## 1. 实验对象与协议

- **帧格式**：`uint32 长度 | uint8 标志 | payload`，标志位 bit0 = END（本方向最后一帧）。
- **客户端语义**：请求帧全部发出后立即 `write_eof()` 半关闭发送方向，读任务并发等待响应的 END 帧。
- **代理两种模式**（同一份背压代码）：
  - `buffer` 整流缓存：见到 END 前把整消息驻留内存，END 到达后一次性重放；
  - `stream` 边读边转：每帧写入后 `await drain()`，只保留对端来不及收的在途字节。
- **背压制造**：回环环境内核 socket 缓冲很大（tcp_wmem 上限 4 MiB），实验用 `--sock-buf` 把代理两侧缓冲压到 16/64 KiB，使慢读能真实阻塞 drain。
- 所有进程以 `python -P -m` 启动，cwd 不进 `sys.path`。

## 2. 阶段 A：三种对端行为下，每一边看见什么

| 场景 | 模式 | 客户端读端结果 | 客户端收到字节 | END | 代理 outcome / 错误 |
|---|---|---|---|---|---|
| early | buffer | `ConnectionResetError: [Errno 104] Connection reset by peer` | 0/16384 | ❌ | error:s2c:ConnectionResetError |
| early | stream | `ConnectionResetError: [Errno 104] Connection reset by peer` | 0/16384 | ❌ | error:s2c:ConnectionResetError |
| late | buffer | 无错误 | 16384/16384 | ✅ | ok |
| late(slowread) | stream | 无错误 | 16384/16384 | ✅ | ok |
| halfread | buffer | 无错误 | 16384/16384 | ✅ | ok |
| halfread | stream | 无错误 | 16384/16384 | ✅ | error:c2s:ConnectionResetError |

### 2.1 字节交付与错误分类明细

#### early / buffer

- **客户端**：发送 32768 B，半关闭 `ok`；接收 0 B，前缀校验连续 0 B，完整匹配 `False`，END `False`，读端错误：ConnectionResetError: [Errno 104] Connection reset by peer
- **代理**：outcome=`error:s2c:ConnectionResetError`，错误：s2c:ConnectionResetError；c2s 转发 32768 B（END=True），s2c 转发 0 B（END=False）
- **服务器**事件：0.141s [server] 早断场景：直接 RST，不发送响应

#### early / stream

- **客户端**：发送 32768 B，半关闭 `ok`；接收 0 B，前缀校验连续 0 B，完整匹配 `False`，END `False`，读端错误：ConnectionResetError: [Errno 104] Connection reset by peer
- **代理**：outcome=`error:s2c:ConnectionResetError`，错误：s2c:ConnectionResetError；c2s 转发 32768 B（END=True），s2c 转发 0 B（END=False）
- **服务器**事件：0.137s [server] 早断场景：直接 RST，不发送响应

#### late / buffer

- **客户端**：发送 32768 B，半关闭 `ok`；接收 16384 B，前缀校验连续 16384 B，完整匹配 `True`，END `True`，读端错误：无（干净结束）
- **代理**：outcome=`ok`，错误：无（outcome=ok）；c2s 转发 32768 B（END=True），s2c 转发 16384 B（END=True）
- **服务器**事件：0.138s [server] 收到请求 END，共 8 帧 / 32768 B；0.138s [server] 晚回场景：请求完整（32768 B），休眠 0.8s；0.940s [server] 响应 END 已发出，共 4 帧 / 16384 B

#### late / stream / slowread

- **客户端**：发送 32768 B，半关闭 `ok`；接收 16384 B，前缀校验连续 16384 B，完整匹配 `True`，END `True`，读端错误：无（干净结束）
- **代理**：outcome=`ok`，错误：无（outcome=ok）；c2s 转发 32768 B（END=True），s2c 转发 16384 B（END=True）
- **服务器**事件：0.133s [server] 收到请求 END，共 8 帧 / 32768 B；0.133s [server] 晚回场景：请求完整（32768 B），休眠 0.8s；0.935s [server] 响应 END 已发出，共 4 帧 / 16384 B

#### halfread / buffer

- **客户端**：发送 2097152 B，半关闭 `ok`；接收 16384 B，前缀校验连续 16384 B，完整匹配 `True`，END `True`，读端错误：无（干净结束）
- **代理**：outcome=`ok`，错误：无（outcome=ok）；c2s 转发 2097152 B（END=True），s2c 转发 16384 B（END=True）
- **服务器**事件：0.214s [server] 达到半读阈值 1048576 B，停止读取（保留窗口不还）；0.214s [server] 半读场景：只读了 1048576 B / 2097152 B，end_seen=False, error=None；0.214s [server] 响应开始发送，但请求方向仍在背压中；0.214s [server] 响应 END 已发出，共 4 帧 / 16384 B；0.214s [server] 响应已发完，请求方向仍背压，立即 RST 拆除

#### halfread / stream

- **客户端**：发送 2097152 B，半关闭 `ok`；接收 16384 B，前缀校验连续 16384 B，完整匹配 `True`，END `True`，读端错误：无（干净结束）
- **代理**：outcome=`error:c2s:ConnectionResetError`，错误：c2s:ConnectionResetError；c2s 转发 1277952 B（END=False），s2c 转发 16384 B（END=True）
- **服务器**事件：0.225s [server] 达到半读阈值 1048576 B，停止读取（保留窗口不还）；0.225s [server] 半读场景：只读了 1048576 B / 2097152 B，end_seen=False, error=None；0.225s [server] 响应开始发送，但请求方向仍在背压中；0.225s [server] 响应 END 已发出，共 4 帧 / 16384 B；0.225s [server] 响应已发完，请求方向仍背压，立即 RST 拆除

## 3. 阶段 B：整流缓存 vs 边读边转的内存占用（同一份实验）

载荷 8 MiB，socket 缓冲压到 64 KiB 以制造真实背压。`held 峰值` 是代理自己持有的字节（含帧头）；`tracemalloc 峰值` 是 Python 堆净增量；`RSS 峰值` 是进程级常驻集峰值。

| 背压方向 | 模式 | held 峰值 | tracemalloc 峰值 | RSS 峰值 | drain 最长等待 | 客户端结果 |
|---|---|---|---|---|---|---|
| c2s(后端半读) | buffer | 8.001 MiB | 39.154 MiB | 59960.0 KiB | 0.00 ms | 完整=True, END=True |
| c2s(后端半读) | stream | 0.063 MiB | 7.912 MiB | 27472.0 KiB | 2.19 ms | 完整=True, END=True |
| s2c(客户端慢读) | buffer | 8.001 MiB | 39.153 MiB | 60032.0 KiB | 278.44 ms | 完整=True, END=True |
| s2c(客户端慢读) | stream | 0.063 MiB | 7.909 MiB | 27632.0 KiB | 10.39 ms | 完整=True, END=True |

### 3.1 同场景两种模式的倍数对比

- **c2s(后端半读)**：held 峰值 buffer/stream ≈ **128×**（8.001 MiB vs 0.063 MiB）；tracemalloc 峰值 ≈ **4.9×**（39.154 MiB vs 7.912 MiB）。
- **s2c(客户端慢读)**：held 峰值 buffer/stream ≈ **128×**（8.001 MiB vs 0.063 MiB）；tracemalloc 峰值 ≈ **5.0×**（39.153 MiB vs 7.909 MiB）。

## 4. 断言汇总

共 58 条断言，通过 58 条，失败 0 条。

| 场景/模式 | 断言结果 |
|---|---|
| early/buffer（阶段 A） | ✅ ✅ ✅ ✅ ✅ |
| early/stream（阶段 A） | ✅ ✅ ✅ ✅ ✅ |
| late/buffer（阶段 A） | ✅ ✅ ✅ ✅ ✅ ✅ ✅ |
| late/stream/slowread（阶段 A） | ✅ ✅ ✅ ✅ ✅ ✅ ✅ |
| halfread/buffer（阶段 A） | ✅ ✅ ✅ ✅ ✅ |
| halfread/stream（阶段 A） | ✅ ✅ ✅ ✅ ✅ |
| halfread/buffer/mem（阶段 B） | ✅ ✅ ✅ ✅ ✅ |
| halfread/stream/mem（阶段 B） | ✅ ✅ ✅ ✅ ✅ |
| late/buffer/mem-slowread（阶段 B） | ✅ ✅ ✅ ✅ ✅ ✅ ✅ |
| late/stream/mem-slowread（阶段 B） | ✅ ✅ ✅ ✅ ✅ ✅ ✅ |

- 无失败断言。

## 5. 结论

1. **完成帧不会被慢读/背压吞掉**：halfread 与慢读场景下，无论 buffer 还是 stream，客户端都逐字节收满响应并见到 END。stream 模式把 END 当普通帧排在 drain 队列里，写不动时它和数据一起等待，从机制上不存在“单独丢弃完成帧”的路径。
2. **早断的错误可见性**：后端 RST 时，代理对应泵抛 `ConnectionResetError` 并以 SO_LINGER=0 向前端 RST，客户端读端看到 `ConnectionResetError`、0 字节、无 END；若内核先排队了 FIN，则退化为 `MissingEndFrameError`，两种情况都不会误报成功。
3. **晚回只影响时延不影响正确性**：late 场景所有字节与 END 完整交付，代理 outcome=ok，两个方向的 END 标志均为真。
4. **内存代价同表可比**：8 MiB 载荷下，buffer 的 held 峰值随消息长度 O(n) 增长（≈8 MiB 全量驻留），stream 的 held 峰值恒为单帧 O(1)；tracemalloc 与 RSS 两个独立口径结论一致。
5. **半关闭翻译正确**：客户端 `write_eof` 与协议 END 互相独立，代理只在真的读到 END 帧后才向对端写 EOF，FIN 丢失/乱序不会被误判成消息结束。
