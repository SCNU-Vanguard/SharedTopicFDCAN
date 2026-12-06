# SharedTopicFDCAN

## 1. 模块作用 / Purpose

`SharedTopicFDCAN` 基于 FDCAN（最大 64 字节数据帧）构建跨板 `LibXR::Topic` 双向多路复用桥接。模块支持最多 8 个固定发送槽位与 8 个乱序分片重组接收槽位（单 Topic 最大支持 `4 × 63 = 252 B`），并采用双线程（RX/TX）与无锁 ISR 环形缓冲实现零冲突多 Topic 原子透传，同时通过 `RamFS` 注册 `shared_fdcan:<name>` 在线统计命令。

`SharedTopicFDCAN` provides a deterministic bidirectional `LibXR::Topic` cross-board bridge over CAN-FD (up to 64 B payload per frame). It maps up to 8 fixed TX slots and 8 out-of-order reassembly RX slots (up to `252 B` packed Topic frame), uses a lock-free SPSC RX ring buffer plus dedicated RX/TX threads, and exposes runtime diagnostics via `RamFS` (`shared_fdcan:<name>`).

## 2. 通信协议 / Wire Protocol

| 项目 / Item | 格式 / Encoding | 说明 / Notes |
| --- | --- | --- |
| 11-bit CAN ID | `base_id \| (slot_id << 3) \| chunk_idx` | `tx_base_id` 与 `rx_base_id` 须 `0x40` 对齐且互不相等，`slot_id ∈ [0..7]` |
| 首字节元头 `data[0]` | `((slot_seq & 0x1F) << 3) \| ((total_chunks - 1) & 0x07)` | `total_chunks ∈ [1..4]`，其余最多 63 B 载荷 (`data[1..len-1]`) |
| 帧长量化 / DLC | `{8, 12, 16, 20, 24, 32, 48, 64}` B | 自动按 FDCAN 合法 DLC 向上对齐并补零 |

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

### 依赖与参数 / Dependencies and Parameters

- `fdcan` (`LibXR::FDCAN&`)：支持可变波特率 CAN-FD 的外设实例。 / Bound CAN-FD peripheral reference.
- `ramfs` (`LibXR::RamFS&`)：用于注册 `shared_fdcan:<name>` 统计文件。 / RamFS for diagnostics command.
- `name` (`const char*`, 默认 `"fdcan3"`)：诊断命令后缀名。 / Instance suffix for RamFS command.
- `tx_base_id` / `rx_base_id` (`uint32_t`, 默认 `0x100U` / `0x140U`)：`0x40` 对齐的发送/接收起始标准 ID。 / 64-ID aligned TX/RX base IDs.
- `tx_topics` / `rx_topics`：发送固定槽位绑定（`name, slot_id, min_period_ms[, domain]`）与接收订阅列表。 / TX slot bindings and RX topic list.
- `stale_timeout_ms` (`uint32_t`, 默认 `20U`)：分片重组与发送待发包陈旧丢弃超时 (ms)。 / Stale packet discard timeout (ms).

## 4. Topic 与诊断接口 / Topics and Diagnostics

- 动态绑定用户传入的本地 `LibXR::Topic`（须在 `SharedTopicFDCAN` 构造前由对应生产者模块创建完成）。
- RamFS 命令：`shared_fdcan:<name>`，输出 `online`、`age_ms`、`tx/rx` 计数及 `tx_full/tx_ovw/tx_to/rx_ovf/rx_drop/rx_to`。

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

- **模块依赖 / Module dependencies**：`LibXR`。
- **BSP 硬件要求 / BSP requirements**：启用 STM32H7 FDCAN 外设（例如 `fdcan3`，`.axi_ram` 段用于 1 KB+ DMA/AXI SRAM 静态缓冲）；每套工程单实例运行。
