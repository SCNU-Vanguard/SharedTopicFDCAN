# SharedTopicFDCAN

基于 CAN-FD 槽池乱序重组的多 Topic 跨板通信模块 / CAN-FD slot-pool multi-Topic cross-board bridge with out-of-order reassembly

## 1. 模块作用 / Purpose

`SharedTopicFDCAN` 基于 FDCAN（单帧最大 64 B 载荷）构建跨板 `LibXR::Topic` 双向多路复用桥接。模块提供最多 8 个固定发送槽位与 8 个乱序分片重组接收槽位（单 Topic 最大支持 `4 × 63 = 252` B），采用 ISR 单生产者单消费者无锁环形队列 `rx_ring`、独立 RX/TX 线程以及构造时动态分配的收发槽池完成多 Topic 原子透传，并在 `RamFS` 中注册 `shared_fdcan:<name>` 在线诊断命令。

`SharedTopicFDCAN` provides a bidirectional `LibXR::Topic` cross-board bridge over CAN-FD (up to 64 B payload per frame). It supports up to 8 fixed TX slots and 8 out-of-order reassembly RX slots (up to `252` B packed Topic packet), combines a lock-free SPSC ISR ring buffer `rx_ring`, dedicated RX and TX worker threads, and dynamically allocated slot storage on construction, and registers the `shared_fdcan:<name>` diagnostic command in `RamFS`.

## 2. 控制路径与约定 / Control Paths and Conventions

### 2.1 帧格式与协议布局 / Wire Protocol Layout

| 项目 | 编码格式 | 说明 |
| --- | --- | --- |
| 11-bit CAN ID | `base_id \| (slot_id << 3) \| chunk_idx` | `tx_base_id` 与 `rx_base_id` 须 `0x40` 对齐且互不相等，`slot_id` 取 `0..7` |
| 首字节元头 `data[0]` | `((slot_seq & 0x1F) << 3) \| ((total_chunks - 1) & 0x07)` | `total_chunks` 取 `1..4`，其余最多 63 B 载荷 (`data[1..len-1]`) |
| 帧长量化 DLC | `{0..8, 12, 16, 20, 24, 32, 48, 64}` B | 按 FDCAN 合法 DLC 向上对齐并补零 |

| Item | Encoding | Notes |
| --- | --- | --- |
| 11-bit CAN ID | `base_id \| (slot_id << 3) \| chunk_idx` | `tx_base_id` and `rx_base_id` are `0x40`-aligned and distinct; `slot_id` in `0..7` |
| Byte-0 metadata `data[0]` | `((slot_seq & 0x1F) << 3) \| ((total_chunks - 1) & 0x07)` | `total_chunks` in `1..4`; remaining up to 63 B payload (`data[1..len-1]`) |
| DLC quantization | `{0..8, 12, 16, 20, 24, 32, 48, 64}` B | Rounded up to the nearest valid CAN-FD DLC and zero-padded |

### 2.2 发送仲裁与接收乱序重组路径 / TX Arbitration and RX Out-of-Order Reassembly

发送固定槽位限频与仲裁路径：`OnTopic` 回调将本地发布的 Topic 数据打包至栈缓冲 `staging`，在 `tx_mutex_` 保护下覆盖写入对应槽位的 `pending_buf`（若旧数据尚未发出则累加 `tx_overwrite_cnt_`）并唤醒发送线程。`RunTxLoop` 按槽位下标 `0..7` 固定优先级顺序轮询。对空闲槽位，`TryStartNextInflight` 先检查 `pending_stamp_us` 是否超过 `stale_timeout_ms_`（超时则丢弃并累加 `tx_timeout_cnt_`），再检查 `min_period_ms` 最小发送间隔，满足后递增 5-bit `slot_seq` 并将数据拷贝至 `inflight_buf`。发送阶段逐片构造 CAN-FD 帧并调用 `fdcan_->AddMessage`；若发送邮箱满，则累加 `tx_full_cnt_` 并保留当前 `chunk_idx` 于下一轮继续补发，直至分片全部入队或超过 `stale_timeout_ms_` 放弃本帧。

接收乱序分片重组路径：`OnFdRx` 在回调中校验标准帧 ID 范围 `[rx_base_id_, rx_base_id_ + 0x3F]` 与帧长 `[2, 64]` 后，通过原子写指针 `rx_head_` 写入 SPSC 无锁环形队列 `rx_ring` 并释放 `rx_sem_`。`RunRxLoop` 排空队列调用 `ProcessRxPack`：中间分片校验为满长 64 B；同槽位新 `slot_seq` 到来时立即复位槽位状态并将 `first_rx_us` 锚定于首片到达时刻；同一序列的重复分片校对长度与载荷一致性；有效分片按 `chunk_idx * 63` 偏移写入 `slot.buf` 并置位 `rx_mask`。当 `rx_mask == expected_mask` 时，解析 `LibXR::Topic::PackedDataHeader` 并校验精确包长，随后调用 `server_.ParseData()` 将报文分发至本地订阅者，同时调用 `ExpireRxSlots()` 清理超时未收齐的重组槽位。

TX fixed-slot rate-limit and arbitration path: `OnTopic` packs published messages into `staging`, overwrites the slot's `pending_buf` under `tx_mutex_` (incrementing `tx_overwrite_cnt_` if prior data was unsent), and signals the TX thread. `RunTxLoop` scans slots `0..7` in fixed priority order. For idle slots, `TryStartNextInflight` discards pending data older than `stale_timeout_ms_` (`tx_timeout_cnt_`), enforces `min_period_ms`, increments the 5-bit `slot_seq`, and promotes the frame to `inflight_buf`. Chunks are queued via `fdcan_->AddMessage`; on queue backpressure (`tx_full_cnt_`), `chunk_idx` is preserved to resume on the next iteration until all chunks are queued or `stale_timeout_ms_` expires.

RX out-of-order reassembly path: `OnFdRx` validates the standard ID range `[rx_base_id_, rx_base_id_ + 0x3F]` and length `[2, 64]`, pushes packets into the lock-free SPSC ring `rx_ring` via `rx_head_`, and posts `rx_sem_`. `RunRxLoop` drains the ring into `ProcessRxPack`, which verifies 64 B middle chunks, resets slot state and anchors `first_rx_us` on a new `slot_seq`, checks duplicate chunks for matching length and payload, writes chunks at `chunk_idx * 63`, and tracks `rx_mask`. Once `rx_mask == expected_mask`, it validates `LibXR::Topic::PackedDataHeader` exact length and dispatches the packet through `server_.ParseData()`, while `ExpireRxSlots()` retires incomplete sequences past `stale_timeout_ms_`.

## 3. 构造接口 / Constructor

```cpp
SharedTopicFDCAN(LibXR::FDCAN& fdcan,
                 LibXR::RamFS& ramfs,
                 const char* name = "fdcan3",
                 uint32_t tx_base_id = 0x100U,
                 uint32_t rx_base_id = 0x140U,
                 std::initializer_list<SlotTopicConfig> tx_topics = {},
                 std::initializer_list<TopicConfig> rx_topics = {},
                 uint32_t stale_timeout_ms = 20U)
```

依赖：

- `fdcan`：`LibXR::FDCAN&`，绑定的 CAN-FD 外设实例。
- `ramfs`：`LibXR::RamFS&`，用于注册 `shared_fdcan:<name>` 在线诊断文件。

配置参数：

- `name`：`const char*`，诊断命令后缀名，默认 `"fdcan3"`。
- `tx_base_id`、`rx_base_id`：`uint32_t`，`0x40` 对齐且互不相等的发送与接收起始标准 ID，默认 `0x100U` 与 `0x140U`。
- `tx_topics`：`std::initializer_list<SlotTopicConfig>`，发送固定槽位配置列表（`name`、`slot_id`、`min_period_ms` 默认 `0U`、`domain` 默认 `"libxr_def_domain"`），默认空列表。
- `rx_topics`：`std::initializer_list<TopicConfig>`，接收 Topic 配置列表（`name`、`domain` 默认 `"libxr_def_domain"`），默认空列表。
- `stale_timeout_ms`：`uint32_t`，分片重组与发送等待陈旧超时阈值 (ms)，默认 `20U`。

Dependencies:

- `fdcan`: `LibXR::FDCAN&`, bound CAN-FD peripheral instance.
- `ramfs`: `LibXR::RamFS&`, `RamFS` instance registering `shared_fdcan:<name>`.

Configuration parameters:

- `name`: `const char*`, suffix for the `RamFS` diagnostic command, default `"fdcan3"`.
- `tx_base_id`, `rx_base_id`: `uint32_t`, distinct `0x40`-aligned standard base IDs for TX and RX, default `0x100U` and `0x140U`.
- `tx_topics`: `std::initializer_list<SlotTopicConfig>`, TX fixed-slot bindings (`name`, `slot_id`, `min_period_ms` default `0U`, `domain` default `"libxr_def_domain"`), default empty.
- `rx_topics`: `std::initializer_list<TopicConfig>`, RX Topic subscriptions (`name`, `domain` default `"libxr_def_domain"`), default empty.
- `stale_timeout_ms`: `uint32_t`, stale packet timeout in ms for TX pending/inflight frames and RX reassembly, default `20U`.

## 4. Topic

模块动态绑定构造参数 `tx_topics` 与 `rx_topics` 指定的本地 `LibXR::Topic`（对应 Topic 由各生产者或消费者模块在构造 `SharedTopicFDCAN` 前创建）。通过 `RamFS` 注册 `shared_fdcan:<name>` 诊断命令，输出 `online`、`age_ms`、`tx`、`rx`、`tx_full`、`tx_ovw`、`tx_to`、`rx_ovf`、`rx_drop` 与 `rx_to` 统计计数。

The Module dynamically binds the local `LibXR::Topic` instances listed in `tx_topics` and `rx_topics` (created prior to constructing `SharedTopicFDCAN`). It also registers `shared_fdcan:<name>` in `RamFS` to report `online`, `age_ms`, `tx`, `rx`, `tx_full`, `tx_ovw`, `tx_to`, `rx_ovf`, `rx_drop`, and `rx_to` counters.

## 5. 配置示例 / Configuration Example

```yaml
modules:
  - module: SCNU-Vanguard/SharedTopicFDCAN
    id: canfd_bridge
    args:
      - fdcan: fdcan3
      - ramfs: ramfs
      - name: "upper"
      - tx_base_id: 0x100U
      - rx_base_id: 0x140U
      - tx_topics: '{{"sentry_ctrl_sync", 0, 5}, {"chassis_cmd", 1, 10}}'
      - rx_topics: '{"turtle_base_status", "launcher_ref"}'
      - stale_timeout_ms: 20U
```

## 6. 依赖与硬件 / Dependencies and Hardware

依赖模块：`LibXR`。

硬件与 BSP 要求：启用具备可变波特率与 64 B 帧长支持的 FDCAN 外设（例如 `fdcan3`）；模块内部收发槽池在构造时通过 `new` 动态分配，可按独立基址创建多个桥接实例。

Module dependency: `LibXR`.

Hardware and BSP requirements: a CAN-FD peripheral supporting flexible data rate and 64 B payloads (such as `fdcan3`); the internal RX/TX pools are dynamically allocated on construction via `new`, allowing multiple bridge instances with distinct base IDs.
