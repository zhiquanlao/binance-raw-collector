# Binance Raw Collector and Orderbook Reconstruction Validator / Binance 数据采集器及订单簿重建

## Orderbook data structure

- Fast, cache-friendly orderbook structure with no branch-prediction failures on updates.
- Based on the approach in “When Nanoseconds Matter: Ultrafast Trading Systems in C++ – David Gross – CppCon 2024”.

## 订单簿数据结构

- 高速、缓存友好的订单簿结构，更新时不会引入分支预测失败。
- 基于演讲 “When Nanoseconds Matter: Ultrafast Trading Systems in C++ – David Gross – CppCon 2024” 的实现思路。


### What this project does

This Rust project contains:

- **A raw data collector** (`binance_raw_collector`):
  - Connects to Binance Futures (USD-M) WebSocket streams:
    - `btcusdt@depth@100ms`
    - `btcusdt@depth10@100ms`
  - Writes all raw WebSocket payloads to text files (one JSON message per line).
  - For the `depth@100ms` stream only:
    - Waits until the first `depthUpdate` is received
    - Fetches a REST depth snapshot (`/fapi/v1/depth?symbol=BTCUSDT&limit=1000`)
    - Writes the raw snapshot JSON to the same output file before writing WS messages
  - On periodic reconnect / EOF / errors, writes a marker line:
    - `=== RECONNECTION MARKER ===`

- **An offline orderbook reconstruction & validator** (`reconstruct_validate`):
  - Reads your saved `*_depth.txt` (snapshot + depth stream) and `*_depth10.txt` (top-10 “ground truth” stream).
  - Reconstructs an orderbook from:
    - REST snapshot (`lastUpdateId`, `bids`, `asks`)
    - WS depth updates (`U`, `u`, `pu`, `b`, `a`)
  - Compares the reconstructed top-10 levels against `depth10` whenever both have the same `u`.
  - Detects sequencing gaps (e.g. `pu != prev_u`), prints the gap, and refetches a fresh snapshot to restart.

### How to run: data collection

From the project directory:

```bash
cd binance_raw_collector
cargo run --release
```

Outputs:

- `logs/{timestamp}_depth.txt`
  - First line: raw REST snapshot JSON
  - Following lines: raw WS messages from `btcusdt@depth@100ms`
  - Marker lines on reconnect: `=== RECONNECTION MARKER ===`
- `logs/{timestamp}_depth10.txt`
  - Raw WS messages from `btcusdt@depth10@100ms`
  - Marker lines on reconnect: `=== RECONNECTION MARKER ===`

### How to run: validation (offline reconstruction)

The validator binary reads the saved log files and performs reconstruction + comparison.

```bash
cd binance_raw_collector
cargo run --release --bin reconstruct_validate -- \
  "logs/1768811454120_depth.txt" \
  "logs/1768811454120_depth10.txt" \
  1000 \
  > validation_result.log
```

- The last argument is **N**: how many “best” price levels from each WS update to apply:
  - bids: highest prices
  - asks: lowest prices
  - If omitted, the tool uses its internal default.



---


### 项目相关

本项目包含两部分：

- **数据采集器**（`binance_raw_collector`）：
  - 连接 Binance 合约（USD-M）WebSocket：
    - `btcusdt@depth@100ms`
    - `btcusdt@depth10@100ms`
  - 将 所有 WebSocket 消息 payload 原样写入 `.txt` 文件（每行一条 JSON）。
  - 对于 `depth@0ms`（只对这个流）：
    - 程序启动后先等待收到第一条 `depthUpdate`
    - 随后请求 REST 深度快照：`/fapi/v1/depth?symbol=BTCUSDT&limit=1000`
    - 将 REST 快照原始 JSON 写入到同一个输出文件的第一行，然后再开始写 WS 消息
  - 发生周期性重连 / EOF / 读写错误时，会在对应文件中写入一行标记：
    - `=== RECONNECTION MARKER ===`

- **离线订单簿重建与验证工具**（`reconstruct_validate`）：
  - 读取采集到的 `*_depth.txt`（包含快照 + depth 流）和 `*_depth10.txt`（top10 “ground truth” 流）。
  - 使用以下数据进行订单簿重建：
    - REST snapshot：`lastUpdateId`, `bids`, `asks`
    - WS depthUpdate：`U`, `u`, `pu`, `b`, `a`
  - 当重建出来的订单簿事件 `u` 与 `depth10` 的 `u` 相同时，比较双方的 Top 10 档位。
  - 检测消息序列断档（例如 `pu != prev_u`），打印 gap 信息，然后重新拉取快照并重新开始对齐（re-bridge）。

### 如何运行：数据采集

在项目目录下执行：

```bash
cd binance_raw_collector
cargo run --release
```

输出文件：

- `logs/{timestamp}_depth.txt`
  - 第一行：REST 快照原始 JSON
  - 后续每行：`btcusdt@depth@100ms` 的 WS 原始消息
  - 重连标记行：`=== RECONNECTION MARKER ===`
- `logs/{timestamp}_depth10.txt`
  - 每行：`btcusdt@depth10@100ms` 的 WS 原始消息
  - 重连标记行：`=== RECONNECTION MARKER ===`

### 如何运行：离线验证（订单簿重建）

该工具读取日志文件，进行重建并与 `depth10` 对比：

```bash
cd binance_raw_collector
cargo run --release --bin reconstruct_validate -- \
  "logs/1768811454120_depth.txt" \
  "logs/1768811454120_depth10.txt" \
  1000 \
  > validation_result.log
```

- 最后一个参数是 **N**：每条 WS 更新中只应用“最优的 N 档”：
  - bid：按价格从高到低选 N 档
  - ask：按价格从低到高选 N 档
  - 不传则使用程序内部默认值



# Binance Raw Collector

A Rust application that collects raw WebSocket messages from Binance's depth and depth10 streams for BTCUSDT.

## Features

- Connects to `btcusdt@depth@100ms` stream
- Connects to `btcusdt@depth10@100ms` stream
- Fetches REST snapshot after first depthUpdate message
- Dumps all raw messages to text files
- Handles reconnections with marker lines
- No orderbook reconstruction (raw message dumps only)

## Usage

```bash
cargo run --release
```

The application will:
1. Create a `logs/` directory if it doesn't exist
2. Create two output files:
   - `logs/{timestamp}_depth.txt` - Contains REST snapshot + all depth stream messages
   - `logs/{timestamp}_depth10.txt` - Contains all depth10 stream messages

## Output Format

### Depth Stream (`*_depth.txt`)
1. First line: Raw REST snapshot JSON (fetched after first depthUpdate)
2. Subsequent lines: All WebSocket messages (one per line)
3. Reconnection markers: `=== RECONNECTION MARKER ===`

### Depth10 Stream (`*_depth10.txt`)
1. All WebSocket messages (one per line)
2. Reconnection markers: `=== RECONNECTION MARKER ===`

## Requirements

- Rust 2021 edition or later
- Internet connection to Binance API

## Dependencies

- `anyhow` - Error handling
- `libc` - System calls for polling
- `rand` - Random number generation for backoff
- `rustls` - TLS connections
- `webpki-roots` - Root certificates

