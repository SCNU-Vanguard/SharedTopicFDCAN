#pragma once

// clang-format off
/* === MODULE MANIFEST V2 ===
module_description: 基于 CAN-FD 槽池乱序重组的多 Topic 跨板通信模块 / CAN-FD slot-pool multi-Topic cross-board bridge with out-of-order reassembly
depends: []
=== END MANIFEST === */
// clang-format on

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <initializer_list>
#include <new>

#include "can.hpp"
#include "crc.hpp"
#include "libxr_def.hpp"
#include "libxr_type.hpp"
#include "logger.hpp"
#include "message.hpp"
#include "mutex.hpp"
#include "ramfs.hpp"
#include "semaphore.hpp"
#include "thread.hpp"
#include "timebase.hpp"

/**
 * @brief 基于 FDCAN 11-bit ID 槽位编码的通用跨板多 Topic 收发桥接模块。
 *        Generic CAN-FD multi-Topic cross-board bridge using 11-bit slot/chunk IDs.
 *
 * @note 11-bit CAN ID 布局: `base_id | (slot_id << 3) | chunk_idx`；
 *       每片首字节元头: `((slot_seq & 0x1F) << 3) | ((total_chunks - 1) & 0x07)`；
 *       内部环形队列与收发槽池存放于 `.axi_ram` 静态存储区（单实例独占）。
 *       11-bit CAN ID layout: `base_id | (slot_id << 3) | chunk_idx`;
 *       chunk byte-0 metadata: `((slot_seq & 0x1F) << 3) | ((total_chunks - 1) & 0x07)`;
 *       RX ring and slot pools reside in static `.axi_ram` storage (single instance).
 */
class SharedTopicFDCAN
{
 public:
  static constexpr size_t SLOT_COUNT =
      8U;  ///< 固定 TX/RX 槽位上限 Fixed TX/RX slot pool capacity
  static constexpr size_t MAX_CHUNKS =
      4U;  ///< 单帧最大分片数 Max chunks per Topic packet
  static constexpr size_t CHUNK_PAYLOAD_BYTES =
      63U;  ///< 每片有效载荷字节数 Payload bytes per FD chunk
  static constexpr size_t MAX_FRAME_BYTES =
      MAX_CHUNKS *
      CHUNK_PAYLOAD_BYTES;  ///< 单 Topic 最大包长（252 B） Max Topic packet bytes (252 B)
  static constexpr size_t RX_QUEUE_CAPACITY =
      64U;  ///< ISR 无锁环形队列深度 ISR SPSC ring queue capacity

  /**
   * @brief 返回静态 AXI SRAM 存储区占用的字节数。
   *        Return the static AXI SRAM storage size in bytes.
   *
   * @return `AxiStorage` 结构体字节大小。
   *         Size of `AxiStorage` in bytes.
   */
  static constexpr size_t AxiStorageBytes();

  /**
   * @brief 接收端 Topic 配置。
   *        RX Topic configuration.
   */
  struct TopicConfig
  {
    const char* name;                         ///< Topic 名称 Topic name
    const char* domain = "libxr_def_domain";  ///< Topic 所属域名称 Topic domain name

    /**
     * @brief 以默认域构造接收 Topic 配置。
     *        Construct an RX Topic configuration in the default domain.
     *
     * @param name Topic 名称。
     *             Topic name.
     */
    TopicConfig(const char* name) : name(name) {}

    /**
     * @brief 指定域名构造接收 Topic 配置。
     *        Construct an RX Topic configuration with an explicit domain.
     *
     * @param name Topic 名称。
     *             Topic name.
     * @param domain Topic 所属域名称。
     *               Topic domain name.
     */
    TopicConfig(const char* name, const char* domain) : name(name), domain(domain) {}
  };

  /**
   * @brief 发送端固定槽位绑定配置。
   *        TX fixed-slot Topic configuration.
   */
  struct SlotTopicConfig
  {
    const char* name;             ///< Topic 名称 Topic name
    uint8_t slot_id;              ///< 绑定发送槽号（0~7） Bound TX slot index (0..7)
    uint32_t min_period_ms = 0U;  ///< 最小发送间隔（ms） Minimum TX interval (ms)
    const char* domain = "libxr_def_domain";  ///< Topic 所属域名称 Topic domain name

    /**
     * @brief 以默认域构造发送槽 Topic 配置。
     *        Construct a TX slot Topic configuration in the default domain.
     *
     * @param name Topic 名称。
     *             Topic name.
     * @param slot_id 绑定发送槽号（0~7）。
     *                Bound TX slot index (0..7).
     * @param min_period_ms 最小发送间隔（ms），默认为 `0`。
     *                      Minimum TX interval in ms, defaults to `0`.
     */
    SlotTopicConfig(const char* name, uint8_t slot_id, uint32_t min_period_ms = 0U)
        : name(name), slot_id(slot_id), min_period_ms(min_period_ms)
    {
    }

    /**
     * @brief 指定域名构造发送槽 Topic 配置。
     *        Construct a TX slot Topic configuration with an explicit domain.
     *
     * @param name Topic 名称。
     *             Topic name.
     * @param slot_id 绑定发送槽号（0~7）。
     *                Bound TX slot index (0..7).
     * @param min_period_ms 最小发送间隔（ms）。
     *                      Minimum TX interval in ms.
     * @param domain Topic 所属域名称。
     *               Topic domain name.
     */
    SlotTopicConfig(const char* name, uint8_t slot_id, uint32_t min_period_ms,
                    const char* domain)
        : name(name), slot_id(slot_id), min_period_ms(min_period_ms), domain(domain)
    {
    }
  };

  /**
   * @brief 构造 SharedTopicFDCAN 桥接模块，绑定 FDCAN 过滤窗口、注册收发 Topic
   *        并启动收发线程。
   *        Construct SharedTopicFDCAN bridge, register the FDCAN filter window, bind
   *        RX/TX Topics, and start RX/TX worker threads.
   *
   * @param fdcan 绑定的 FDCAN 外设引用。
   *              Bound FDCAN peripheral reference.
   * @param ramfs RamFS 诊断文件系统引用（注册 `shared_fdcan:<name>` 命令）。
   *              RamFS instance for registering the `shared_fdcan:<name>` command.
   * @param name 实例后缀名，用于生成 RamFS 命令名称。
   *             Instance suffix used to form the RamFS command name.
   * @param tx_base_id 发送基址 ID（须 0x40 对齐）。
   *                   64-ID aligned TX base ID.
   * @param rx_base_id 接收基址 ID（须 0x40 对齐且与 `tx_base_id` 不同）。
   *                   64-ID aligned RX base ID distinct from `tx_base_id`.
   * @param tx_topics 发送 Topic 与槽位映射配置列表。
   *                  Initializer list of TX slot Topic bindings.
   * @param rx_topics 接收 Topic 配置列表。
   *                  Initializer list of RX Topic subscriptions.
   * @param stale_timeout_ms 分片重组与发送等待陈旧超时阈值（ms）。
   *                         Stale timeout threshold in ms for RX reassembly and TX
   * pending.
   */
  SharedTopicFDCAN(LibXR::FDCAN& fdcan, LibXR::RamFS& ramfs, const char* name = "fdcan3",
                   uint32_t tx_base_id = 0x100U, uint32_t rx_base_id = 0x140U,
                   std::initializer_list<SlotTopicConfig> tx_topics = {},
                   std::initializer_list<TopicConfig> rx_topics = {},
                   uint32_t stale_timeout_ms = 20U)
      : fdcan_(std::addressof(fdcan)),
        tx_base_id_(tx_base_id),
        rx_base_id_(rx_base_id),
        stale_timeout_ms_(stale_timeout_ms),
        server_(MAX_FRAME_BYTES),
        cmd_file_(InitCmdFile(name)),
        storage_(AcquireStorage())
  {
    ASSERT((tx_base_id_ & 0x3FU) == 0U);
    ASSERT((rx_base_id_ & 0x3FU) == 0U);
    ASSERT(tx_base_id_ != rx_base_id_);

    // 预热 CRC8 查找表，保证 Topic::Server 与 PackRaw 后续无竞争
    static_cast<void>(LibXR::CRC8::Calculate(nullptr, 0U));

    // 配置 FDCAN 自动重传（仅修改 mode.one_shot = false 与 fd_mode，不改变位时序）
    LibXR::FDCAN::Configuration fd_cfg{};
    fd_cfg.mode.one_shot = false;
    fd_cfg.fd_mode.fd_enabled = true;
    fd_cfg.fd_mode.brs = true;
    fd_cfg.fd_mode.esi = false;
    ASSERT(fdcan_->SetConfig(fd_cfg) == LibXR::ErrorCode::OK);

    // 注册 RX Topics 到本地 Server
    for (const auto& config : rx_topics)
    {
      auto domain = LibXR::Topic::Domain(config.domain);
      auto topic = LibXR::Topic::Find(config.name, &domain);
      if (topic == nullptr)
      {
        XR_LOG_ERROR("SharedTopicFDCAN RX topic not found: %s/%s", config.domain,
                     config.name);
        libxr_fatal_error(__FILE__, __LINE__, false);
      }
      ASSERT(LibXR::Topic(topic).PayloadSize() + LibXR::Topic::PACK_BASE_SIZE <=
             MAX_FRAME_BYTES);
      server_.Register(topic);
    }

    // 注册 TX Topics 并绑定固定槽位（保证每槽单主、无同槽混抢）
    bool slot_used[SLOT_COUNT] = {};
    for (const auto& config : tx_topics)
    {
      ASSERT(config.slot_id < SLOT_COUNT);
      ASSERT(!slot_used[config.slot_id]);
      slot_used[config.slot_id] = true;

      auto domain = LibXR::Topic::Domain(config.domain);
      auto topic_handle = LibXR::Topic::Find(config.name, &domain);
      if (topic_handle == nullptr)
      {
        XR_LOG_ERROR("SharedTopicFDCAN TX topic not found: %s/%s", config.domain,
                     config.name);
        libxr_fatal_error(__FILE__, __LINE__, false);
      }
      const size_t max_pkt_size =
          LibXR::Topic(topic_handle).PayloadSize() + LibXR::Topic::PACK_BASE_SIZE;
      ASSERT(max_pkt_size <= MAX_FRAME_BYTES);

      storage_->tx_slots[config.slot_id].configured = true;
      storage_->tx_slots[config.slot_id].min_period_ms = config.min_period_ms;

      void (*cb_fn)(bool, CallbackInfo, const LibXR::Topic::RawMessageView&) =
          [](bool in_isr, CallbackInfo info, const LibXR::Topic::RawMessageView& msg)
      { info.self->OnTopic(in_isr, info.slot_id, info.topic, msg); };

      auto msg_cb = LibXR::Topic::Callback::Create(
          cb_fn, CallbackInfo{this, topic_handle, config.slot_id});
      LibXR::Topic topic(topic_handle);
      topic.RegisterCallback(msg_cb);
    }

    auto rx_cb = LibXR::FDCAN::CallbackFD::Create(
        [](bool in_isr, SharedTopicFDCAN* self, const LibXR::FDCAN::FDPack& pack)
        { self->OnFdRx(in_isr, pack); }, this);
    fdcan_->Register(rx_cb, LibXR::FDCAN::Type::STANDARD,
                     LibXR::FDCAN::FilterMode::ID_RANGE, rx_base_id_,
                     rx_base_id_ + 0x3FU);

    ramfs.Add(cmd_file_);

    rx_thread_.Create<SharedTopicFDCAN*>(this, RxThread, "fdcan_rx", 2048,
                                         LibXR::Thread::Priority::HIGH);
    tx_thread_.Create<SharedTopicFDCAN*>(this, TxThread, "fdcan_tx", 2048,
                                         LibXR::Thread::Priority::HIGH);
  }

  SharedTopicFDCAN(const SharedTopicFDCAN&) = delete;
  SharedTopicFDCAN& operator=(const SharedTopicFDCAN&) = delete;

  /**
   * @brief 查询最近一次成功接收并校验交付包的年龄（ms）；未曾收到返回 `UINT32_MAX`。
   *        Get the age in milliseconds since the last verified RX packet delivery;
   *        returns `UINT32_MAX` if no valid packet has ever been received.
   *
   * @return 距离最近有效接收的毫秒数，或 `UINT32_MAX`。
   *         Elapsed milliseconds since the last valid RX, or `UINT32_MAX`.
   */
  uint32_t GetLastValidRxAgeMs() const
  {
    const uint32_t last_ms = last_valid_rx_ms_.load(std::memory_order_acquire);
    if (!has_valid_rx_.load(std::memory_order_acquire))
    {
      return UINT32_MAX;
    }
    return static_cast<uint32_t>(LibXR::Timebase::GetMilliseconds()) - last_ms;
  }

  /**
   * @brief 查询最近一次有效接收是否在给定超时阈值内。
   *        Check whether a valid packet arrived within `timeout_ms`.
   *
   * @param timeout_ms 超时阈值（ms）。
   *                   Online timeout threshold in milliseconds.
   * @return `true` 表示链路在线，`false` 表示超时或未收到数据。
   *         `true` if online within `timeout_ms`, `false` otherwise.
   */
  bool IsOnline(uint32_t timeout_ms = 100U) const
  {
    return GetLastValidRxAgeMs() <= timeout_ms;
  }

  /**
   * @brief 监控周期空钩子，保留以适配统一模块接口。
   *        Empty periodic monitor hook kept for uniform module interface compatibility.
   */
  void OnMonitor() {}

 private:
  /**
   * @brief Topic 回调绑定上下文信息。
   *        Callback context passed to Topic subscription handlers.
   */
  struct CallbackInfo
  {
    SharedTopicFDCAN* self;           ///< 所属桥接实例指针 Owning bridge instance pointer
    LibXR::Topic::TopicHandle topic;  ///< 关联的 Topic 句柄 Associated Topic handle
    uint8_t slot_id;                  ///< 绑定的发送槽号 Bound TX slot index
  };

  /**
   * @brief 单个发送槽位的双缓冲邮箱状态（待发覆盖区 + 在途分片状态）。
   *        Double-buffered TX mailbox state for one slot (pending + inflight).
   */
  struct TxMailbox
  {
    bool configured = false;      ///< 槽位是否已配置绑定 Topic Whether slot is configured
    uint32_t min_period_ms = 0U;  ///< 最小发送间隔（ms） Minimum TX period (ms)
    bool pending_valid =
        false;                ///< 待发送区是否有有效数据 Whether pending buffer is valid
    size_t pending_len = 0U;  ///< 待发送数据包长度（B） Pending packet length (B)
    LibXR::MicrosecondTimestamp pending_stamp_us =
        0U;                    ///< 待发送入队微秒时间戳 Pending enqueue timestamp (us)
    uint32_t last_tx_ms = 0U;  ///< 上次启动发送的毫秒时刻 Last TX start timestamp (ms)
    uint8_t pending_buf[MAX_FRAME_BYTES]{};  ///< 待发送打包数据缓冲区 Pending packed
                                             ///< packet buffer

    bool inflight_active = false;  ///< 当前是否正在分片发送 Whether inflight TX is active
    uint8_t slot_seq =
        0U;  ///< 5 位发送序列号（0..31） 5-bit slot sequence number (0..31)
    uint8_t total_chunks = 0U;  ///< 本帧总分片数 Total chunk count for current frame
    uint8_t chunk_idx = 0U;     ///< 下一个待入队的分片下标 Next chunk index to enqueue
    size_t inflight_len = 0U;   ///< 在途数据包总字节数 Inflight packet byte length
    LibXR::MicrosecondTimestamp inflight_start_us =
        0U;  ///< 在途发送起始微秒时间戳 Inflight start timestamp (us)
    uint8_t inflight_buf[MAX_FRAME_BYTES]{};  ///< 在途分片源数据缓冲区 Inflight packet
                                              ///< data buffer
  };

  /**
   * @brief 单个接收槽位的分片重组状态机。
   *        Per-slot RX chunk reassembly state.
   */
  struct RxSlotState
  {
    bool active = false;         ///< 当前槽位是否处于重组中 Whether reassembly is active
    uint8_t seq = 0U;            ///< 当前重组的 5 位序列号 Active 5-bit sequence number
    uint8_t total_chunks = 0U;   ///< 期望总分片数 Expected total chunk count
    uint8_t expected_mask = 0U;  ///< 期望收齐的分片位掩码 Expected chunk bitmask
    uint8_t rx_mask = 0U;        ///< 已收到的分片位掩码 Received chunk bitmask
    uint8_t last_len = 0U;  ///< 末片 FDCAN 帧长（含 1 B 元头） Final chunk FDCAN length
    LibXR::MicrosecondTimestamp first_rx_us =
        0U;  ///< 本序列首片到达时间 First chunk RX timestamp (us)
    uint8_t
        buf[MAX_FRAME_BYTES]{};  ///< 分片重组载荷缓冲区 Chunk reassembly payload buffer
  };

  /**
   * @brief 放置于 AXI SRAM 的静态收发缓冲池集合。
   *        Static RX/TX buffer pool collection placed in AXI SRAM.
   */
  struct AxiStorage
  {
    LibXR::FDCAN::FDPack
        rx_ring[RX_QUEUE_CAPACITY]{};  ///< ISR 单生产者单消费者接收环形队列 ISR SPSC RX
                                       ///< ring buffer
    TxMailbox tx_slots[SLOT_COUNT]{};  ///< 发送槽位邮箱数组 TX slot mailbox array
    RxSlotState
        rx_slots[SLOT_COUNT]{};  ///< 接收槽位重组状态数组 RX slot reassembly array
  };

  /**
   * @brief 获取并初始化静态 AXI SRAM 存储区指针（在 `.cpp` 中实现）。
   *        Acquire and placement-construct the static AXI SRAM storage (defined in
   * `.cpp`).
   *
   * @return 指向 `AxiStorage` 实例的指针。
   *         Pointer to the `AxiStorage` instance.
   */
  static AxiStorage* AcquireStorage();

  /**
   * @brief 格式化实例诊断命令名并创建对应的 RamFS 文件对象。
   *        Format the instance diagnostic command name and create the RamFS file object.
   *
   * @param name 实例后缀名（为空时回退 `"fdcan"`）。
   *             Instance suffix name (falls back to `"fdcan"` when null).
   * @return 创建的 `RamFS::File` 对象。
   *         Created `RamFS::File` object.
   */
  LibXR::RamFS::File InitCmdFile(const char* name)
  {
    const char* safe_name = (name != nullptr) ? name : "fdcan";
    std::snprintf(cmd_name_, sizeof(cmd_name_), "shared_fdcan:%s", safe_name);
    return LibXR::RamFS::CreateFile(cmd_name_, CommandFunc, this);
  }

  /**
   * @brief 将原始字节长度向上量化为合法的 FDCAN DLC 字节长度。
   *        Quantize a raw byte length upward to the nearest valid FDCAN DLC byte length.
   *
   * @param raw_len 原始载荷长度（含 1 字节元头）。
   *                Raw frame byte length including the 1-byte metadata header.
   * @return 量化后的 FDCAN DLC 长度（0..8, 12, 16, 20, 24, 32, 48, 64）。
   *         Quantized FDCAN DLC byte length (0..8, 12, 16, 20, 24, 32, 48, 64).
   */
  static uint8_t QuantizeDlcLen(uint8_t raw_len)
  {
    if (raw_len <= 8U)
    {
      return raw_len;
    }
    if (raw_len <= 12U)
    {
      return 12U;
    }
    if (raw_len <= 16U)
    {
      return 16U;
    }
    if (raw_len <= 20U)
    {
      return 20U;
    }
    if (raw_len <= 24U)
    {
      return 24U;
    }
    if (raw_len <= 32U)
    {
      return 32U;
    }
    if (raw_len <= 48U)
    {
      return 48U;
    }
    return 64U;
  }

  /**
   * @brief Topic 发布回调：将绑定 Topic 的最新消息打包并覆盖写入对应发送槽位。
   *        Topic publish callback that packs the latest message and overwrites the bound
   *        TX slot pending buffer.
   *
   * @param in_isr 是否在中断上下文调用（若为 `true` 则丢弃并计数）。
   *               Whether invoked from ISR context (dropped and counted if `true`).
   * @param slot_id 目标发送槽号。
   *                Target TX slot index.
   * @param topic 发布消息的 Topic 句柄。
   *              Handle of the published Topic.
   * @param message 原始消息载荷视图与时间戳。
   *                Raw message payload view and timestamp.
   */
  void OnTopic(bool in_isr, uint8_t slot_id, LibXR::Topic::TopicHandle topic,
               const LibXR::Topic::RawMessageView& message)
  {
    if (in_isr || (slot_id >= SLOT_COUNT))
    {
      tx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    const size_t pkt_size = message.payload.size_ + LibXR::Topic::PACK_BASE_SIZE;
    if (pkt_size > MAX_FRAME_BYTES)
    {
      tx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    uint8_t staging[MAX_FRAME_BYTES];
    if (LibXR::Topic(topic).PackRaw(message.payload,
                                    LibXR::RawData(staging, sizeof(staging)),
                                    message.timestamp) != LibXR::ErrorCode::OK)
    {
      tx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    // 在互斥锁保护下覆盖写入该槽位 pending_buf（最新值覆盖策略），并唤醒发送线程
    // Overwrite the slot's pending_buf under tx_mutex_ (latest-wins) and wake TX thread
    const auto now_us = LibXR::Timebase::GetMicroseconds();
    {
      LibXR::Mutex::LockGuard lock(tx_mutex_);
      TxMailbox& slot = storage_->tx_slots[slot_id];
      if (!slot.configured)
      {
        return;
      }
      if (slot.pending_valid)
      {
        tx_overwrite_cnt_.fetch_add(1U, std::memory_order_relaxed);
      }
      std::memcpy(slot.pending_buf, staging, pkt_size);
      slot.pending_len = pkt_size;
      slot.pending_stamp_us = now_us;
      slot.pending_valid = true;
    }

    tx_sem_.Post();
  }

  /**
   * @brief FDCAN 接收回调：校验帧 ID 范围与长度后写入无锁环形队列并唤醒接收线程。
   *        FDCAN RX callback: validates ID range and length, pushes into the lock-free
   *        ring buffer, and signals the RX thread.
   *
   * @param in_isr 是否在中断上下文调用。
   *               Whether invoked in ISR context.
   * @param pack 接收到的 FDCAN 数据包。
   *             Received FDCAN packet.
   */
  void OnFdRx(bool in_isr, const LibXR::FDCAN::FDPack& pack)
  {
    if ((pack.type != LibXR::FDCAN::Type::STANDARD) || (pack.id < rx_base_id_) ||
        (pack.id > rx_base_id_ + 0x3FU) || (pack.len < 2U) || (pack.len > 64U))
    {
      return;
    }

    // ISR 侧单生产者无锁入队：仅写 rx_ring[head] 后 release 更新 rx_head_，满则计溢丢弃
    // ISR SPSC lock-free push: write rx_ring[head], release rx_head_, drop on full
    const uint32_t head = rx_head_.load(std::memory_order_relaxed);
    const uint32_t next_head = (head + 1U) & (RX_QUEUE_CAPACITY - 1U);
    if (next_head == rx_tail_.load(std::memory_order_acquire))
    {
      rx_overflow_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    storage_->rx_ring[head] = pack;
    rx_head_.store(next_head, std::memory_order_release);
    rx_sem_.PostFromCallback(in_isr);
  }

  /**
   * @brief 接收线程入口静态跳板，转发调用实例成员 `RunRxLoop()`。
   *        Static RX-thread entry trampoline forwarding to `RunRxLoop()`.
   *
   * @param self `SharedTopicFDCAN` 实例指针。
   *             Pointer to the `SharedTopicFDCAN` instance.
   */
  static void RxThread(SharedTopicFDCAN* self) { self->RunRxLoop(); }

  /**
   * @brief 发送线程入口静态跳板，转发调用实例成员 `RunTxLoop()`。
   *        Static TX-thread entry trampoline forwarding to `RunTxLoop()`.
   *
   * @param self `SharedTopicFDCAN` 实例指针。
   *             Pointer to the `SharedTopicFDCAN` instance.
   */
  static void TxThread(SharedTopicFDCAN* self) { self->RunTxLoop(); }

  /**
   * @brief 扫描并清理所有超出 `stale_timeout_ms_` 未完成重组的接收槽位。
   *        Scan and expire all active RX reassembly slots exceeding `stale_timeout_ms_`.
   *
   * @param now_us 当前主机微秒时间戳。
   *               Current host microsecond timestamp.
   */
  void ExpireRxSlots(LibXR::MicrosecondTimestamp now_us)
  {
    for (size_t i = 0; i < SLOT_COUNT; ++i)
    {
      RxSlotState& slot = storage_->rx_slots[i];
      if (slot.active &&
          ((now_us - slot.first_rx_us).ToMillisecond() > stale_timeout_ms_))
      {
        slot.active = false;
        slot.rx_mask = 0U;
        rx_timeout_cnt_.fetch_add(1U, std::memory_order_relaxed);
      }
    }
  }

  /**
   * @brief 解析单片 FDCAN 报文并在收齐同一序列全部分片后重组提交给本地 `Topic::Server`。
   *        Process a single FDCAN chunk, reassemble out-of-order chunks per slot, and
   *        deliver complete packets to `Topic::Server`.
   *
   * @param pack 待处理的 FDCAN 接收报文。
   *             Received FDCAN packet to process.
   * @param now_us 当前主机微秒时间戳。
   *               Current host microsecond timestamp.
   */
  void ProcessRxPack(const LibXR::FDCAN::FDPack& pack, LibXR::MicrosecondTimestamp now_us)
  {
    const uint8_t slot_id = static_cast<uint8_t>((pack.id >> 3) & 0x07U);
    const uint8_t chunk_idx = static_cast<uint8_t>(pack.id & 0x07U);
    const uint8_t meta = pack.data[0];
    const uint8_t slot_seq = static_cast<uint8_t>((meta >> 3) & 0x1FU);
    const uint8_t total_chunks = static_cast<uint8_t>((meta & 0x07U) + 1U);

    if ((slot_id >= SLOT_COUNT) || (total_chunks < 1U) || (total_chunks > MAX_CHUNKS) ||
        (chunk_idx >= total_chunks))
    {
      rx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    // 中间分片严格要求满载荷 64 B（1 B 头 + 63 B 净荷）；末片至少 2 B
    if (((chunk_idx + 1U) < total_chunks) && (pack.len != 64U))
    {
      rx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    RxSlotState& slot = storage_->rx_slots[slot_id];

    // 同槽新序号到来时立即复位旧槽；首次建槽时间戳不被后续重复/乱序分片续期
    if (!slot.active || (slot.seq != slot_seq))
    {
      slot.active = true;
      slot.seq = slot_seq;
      slot.total_chunks = total_chunks;
      slot.expected_mask = static_cast<uint8_t>((1U << total_chunks) - 1U);
      slot.rx_mask = 0U;
      slot.last_len = 0U;
      slot.first_rx_us = now_us;
    }
    else if (slot.total_chunks != total_chunks)
    {
      slot.active = false;
      slot.rx_mask = 0U;
      rx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    const size_t payload_len = static_cast<size_t>(pack.len - 1U);
    const size_t copy_len =
        (payload_len <= CHUNK_PAYLOAD_BYTES) ? payload_len : CHUNK_PAYLOAD_BYTES;
    const size_t offset = static_cast<size_t>(chunk_idx) * CHUNK_PAYLOAD_BYTES;
    const uint8_t chunk_bit = static_cast<uint8_t>(1U << chunk_idx);

    // 重复分片到达时校对长度与载荷一致性；不一致则作废当前序列以防跨帧拼接
    // On duplicate chunk arrival, verify matching length and payload; mismatch aborts
    // sequence
    if ((slot.rx_mask & chunk_bit) != 0U)
    {
      const bool len_mismatch =
          ((chunk_idx + 1U) == total_chunks) && (slot.last_len != pack.len);
      if (len_mismatch || (std::memcmp(&slot.buf[offset], &pack.data[1], copy_len) != 0))
      {
        slot.active = false;
        slot.rx_mask = 0U;
        rx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
      }
      return;
    }

    // 乱序按 chunk_idx * 63 偏移写入重组缓冲，收齐 expected_mask 后校验包头并提交 Server
    // Place chunk at chunk_idx * 63 offset; deliver once rx_mask == expected_mask
    std::memcpy(&slot.buf[offset], &pack.data[1], copy_len);
    slot.rx_mask |= chunk_bit;
    if ((chunk_idx + 1U) == total_chunks)
    {
      slot.last_len = pack.len;
    }

    if (slot.rx_mask != slot.expected_mask)
    {
      return;
    }

    const size_t received_capacity =
        static_cast<size_t>(total_chunks - 1U) * CHUNK_PAYLOAD_BYTES +
        static_cast<size_t>(slot.last_len - 1U);
    bool delivered = false;
    if (received_capacity >= LibXR::Topic::PACK_BASE_SIZE)
    {
      LibXR::Topic::PackedDataHeader hdr{};
      std::memcpy(&hdr, slot.buf, sizeof(hdr));
      const size_t exact_len = LibXR::Topic::PACK_BASE_SIZE + hdr.GetDataLen();
      const size_t min_last_chunk_offset =
          static_cast<size_t>(total_chunks - 1U) * CHUNK_PAYLOAD_BYTES;
      if ((hdr.prefix == LibXR::Topic::PACKET_PREFIX) &&
          (exact_len > min_last_chunk_offset) && (exact_len <= received_capacity))
      {
        if (server_.ParseData(LibXR::ConstRawData{slot.buf, exact_len}) > 0U)
        {
          delivered = true;
        }
      }
    }

    slot.active = false;
    slot.rx_mask = 0U;

    if (delivered)
    {
      const uint32_t now_ms =
          static_cast<uint32_t>(static_cast<uint64_t>(now_us) / 1000ULL);
      rx_packet_cnt_.fetch_add(1U, std::memory_order_relaxed);
      last_valid_rx_ms_.store(now_ms, std::memory_order_release);
      has_valid_rx_.store(true, std::memory_order_release);
    }
    else
    {
      rx_drop_cnt_.fetch_add(1U, std::memory_order_relaxed);
    }
  }

  /**
   * @brief 接收线程主循环：等待信号量唤醒，排空 SPSC 环形队列并定期淘汰超时分片槽。
   *        Main RX thread loop: waits on the semaphore, drains the SPSC ring buffer, and
   *        expires stale reassembly slots.
   */
  void RunRxLoop()
  {
    while (true)
    {
      static_cast<void>(rx_sem_.Wait(5));
      const auto now_us = LibXR::Timebase::GetMicroseconds();

      bool overflowed = false;
      while (true)
      {
        const uint32_t tail = rx_tail_.load(std::memory_order_relaxed);
        if (tail == rx_head_.load(std::memory_order_acquire))
        {
          break;
        }
        const LibXR::FDCAN::FDPack pack = storage_->rx_ring[tail];
        rx_tail_.store((tail + 1U) & (RX_QUEUE_CAPACITY - 1U), std::memory_order_release);
        ProcessRxPack(pack, now_us);
        overflowed = true;
      }

      if (!overflowed)
      {
        ExpireRxSlots(now_us);
      }
      else
      {
        ExpireRxSlots(LibXR::Timebase::GetMicroseconds());
      }
    }
  }

  /**
   * @brief 尝试将指定发送槽位的待发消息提升为在途分片传输状态。
   *        Try to promote a slot's pending message into an active inflight chunked
   * transfer.
   *
   * @param slot_id 发送槽号（0..7）。
   *                TX slot index (0..7).
   * @param now_us 当前主机微秒时间戳。
   *               Current host microsecond timestamp.
   * @param now_ms 当前主机毫秒时间戳。
   *               Current host millisecond timestamp.
   * @return `true` 表示已成功启动新的一帧在途发送，`false` 表示条件未满足或已超时丢弃。
   *         `true` if a new inflight transfer was started, `false` otherwise.
   */
  bool TryStartNextInflight(size_t slot_id, LibXR::MicrosecondTimestamp now_us,
                            uint32_t now_ms)
  {
    LibXR::Mutex::LockGuard lock(tx_mutex_);
    TxMailbox& slot = storage_->tx_slots[slot_id];
    if (!slot.configured || slot.inflight_active || !slot.pending_valid)
    {
      return false;
    }

    // 待发包陈旧超时则丢弃；未达 min_period_ms 时保留 pending_buf 限频等待下一拍
    // Drop stale pending frame; hold pending_buf for rate-limiting if min_period_ms not
    // elapsed
    if ((now_us - slot.pending_stamp_us).ToMillisecond() > stale_timeout_ms_)
    {
      slot.pending_valid = false;
      tx_timeout_cnt_.fetch_add(1U, std::memory_order_relaxed);
      return false;
    }

    if ((slot.min_period_ms > 0U) && ((now_ms - slot.last_tx_ms) < slot.min_period_ms))
    {
      return false;
    }

    // 提升至 inflight_buf 并递增 5-bit 槽位序号，释放 pending 区以接收新发布数据
    // Promote to inflight_buf with incremented 5-bit slot_seq so pending_buf can accept
    // updates
    std::memcpy(slot.inflight_buf, slot.pending_buf, slot.pending_len);
    slot.inflight_len = slot.pending_len;
    slot.pending_valid = false;
    slot.slot_seq = static_cast<uint8_t>((slot.slot_seq + 1U) & 0x1FU);
    slot.total_chunks = static_cast<uint8_t>(
        (slot.inflight_len + CHUNK_PAYLOAD_BYTES - 1U) / CHUNK_PAYLOAD_BYTES);
    slot.chunk_idx = 0U;
    slot.inflight_start_us = now_us;
    slot.inflight_active = true;
    slot.last_tx_ms = now_ms;
    return true;
  }

  /**
   * @brief 发送线程主循环：轮询已配置槽位，推进分片发送并检测发送超时与总线背压。
   *        Main TX thread loop: polls configured slots, transmits chunks, and handles TX
   *        timeouts and bus backpressure.
   */
  void RunTxLoop()
  {
    while (true)
    {
      static_cast<void>(tx_sem_.Wait(1));
      const auto now_us = LibXR::Timebase::GetMicroseconds();
      const uint32_t now_ms =
          static_cast<uint32_t>(static_cast<uint64_t>(now_us) / 1000ULL);

      // 按槽位序号 0..7 固定优先级轮询仲裁；低槽号优先推进待发/在途分片
      // Fixed-priority slot scan (0..7) arbitrates pending promotion and chunk TX
      for (size_t i = 0; i < SLOT_COUNT; ++i)
      {
        TxMailbox& slot = storage_->tx_slots[i];
        if (!slot.configured)
        {
          continue;
        }

        if (!slot.inflight_active)
        {
          static_cast<void>(TryStartNextInflight(i, now_us, now_ms));
        }

        if (!slot.inflight_active)
        {
          continue;
        }

        if ((now_us - slot.inflight_start_us).ToMillisecond() > stale_timeout_ms_)
        {
          slot.inflight_active = false;
          tx_timeout_cnt_.fetch_add(1U, std::memory_order_relaxed);
          continue;
        }

        while (slot.chunk_idx < slot.total_chunks)
        {
          LibXR::FDCAN::FDPack pack{};
          pack.id = tx_base_id_ | (static_cast<uint32_t>(i) << 3U) |
                    static_cast<uint32_t>(slot.chunk_idx);
          pack.type = LibXR::FDCAN::Type::STANDARD;

          const size_t offset = static_cast<size_t>(slot.chunk_idx) * CHUNK_PAYLOAD_BYTES;
          const size_t remaining = slot.inflight_len - offset;
          const size_t payload_len =
              (remaining < CHUNK_PAYLOAD_BYTES) ? remaining : CHUNK_PAYLOAD_BYTES;
          const uint8_t raw_len = static_cast<uint8_t>(1U + payload_len);
          pack.len = QuantizeDlcLen(raw_len);
          std::memset(pack.data, 0, pack.len);
          pack.data[0] = static_cast<uint8_t>(((slot.slot_seq & 0x1FU) << 3U) |
                                              ((slot.total_chunks - 1U) & 0x07U));
          std::memcpy(&pack.data[1], &slot.inflight_buf[offset], payload_len);

          // 总线邮箱满时保留当前 chunk_idx 并退出本槽循环，待下一轮继续补发
          // On TX queue backpressure, keep chunk_idx and yield until next wake
          if (fdcan_->AddMessage(pack) != LibXR::ErrorCode::OK)
          {
            tx_full_cnt_.fetch_add(1U, std::memory_order_relaxed);
            break;
          }
          ++slot.chunk_idx;
        }

        if (slot.chunk_idx >= slot.total_chunks)
        {
          slot.inflight_active = false;
          tx_packet_cnt_.fetch_add(1U, std::memory_order_relaxed);
        }
      }
    }
  }

  /**
   * @brief RamFS `shared_fdcan:<name>` 诊断命令回调，打印在线状态及收发统计计数。
   *        RamFS `shared_fdcan:<name>` diagnostic command callback printing online status
   *        and TX/RX counters.
   *
   * @param self `SharedTopicFDCAN` 实例指针。
   *             Pointer to the `SharedTopicFDCAN` instance.
   * @param argc 参数个数（未使用）。
   *             Argument count (unused).
   * @param argv 参数列表（未使用）。
   *             Argument vector (unused).
   * @return 恒返回 `0`。
   *         Always returns `0`.
   */
  static int CommandFunc(SharedTopicFDCAN* self, int argc, char** argv)
  {
    UNUSED(argc);
    UNUSED(argv);
    LibXR::STDIO::Printf<
        "online=%d age_ms=%lu tx=%lu rx=%lu tx_full=%lu tx_ovw=%lu "
        "tx_to=%lu rx_ovf=%lu rx_drop=%lu rx_to=%lu\r\n">(
        self->IsOnline() ? 1 : 0, static_cast<unsigned long>(self->GetLastValidRxAgeMs()),
        static_cast<unsigned long>(self->tx_packet_cnt_.load()),
        static_cast<unsigned long>(self->rx_packet_cnt_.load()),
        static_cast<unsigned long>(self->tx_full_cnt_.load()),
        static_cast<unsigned long>(self->tx_overwrite_cnt_.load()),
        static_cast<unsigned long>(self->tx_timeout_cnt_.load()),
        static_cast<unsigned long>(self->rx_overflow_cnt_.load()),
        static_cast<unsigned long>(self->rx_drop_cnt_.load()),
        static_cast<unsigned long>(self->rx_timeout_cnt_.load()));
    return 0;
  }

  LibXR::FDCAN* fdcan_;        ///< 绑定的 FDCAN 外设指针 Bound FDCAN peripheral pointer
  uint32_t tx_base_id_;        ///< 64-ID 对齐发送基址 ID 64-ID aligned TX base ID
  uint32_t rx_base_id_;        ///< 64-ID 对齐接收基址 ID 64-ID aligned RX base ID
  uint32_t stale_timeout_ms_;  ///< 收发陈旧超时阈值（ms） Stale timeout threshold (ms)

  LibXR::Topic::Server server_;  ///< 本地接收 Topic 分发服务 Local RX Topic server
  char cmd_name_[32]{};  ///< 格式化后的 RamFS 命令名称 Formatted RamFS command name
  LibXR::RamFS::File cmd_file_;  ///< RamFS 诊断命令文件对象 RamFS diagnostic command file
  AxiStorage* storage_;  ///< AXI SRAM 静态收发存储区指针 Pointer to AXI SRAM storage

  LibXR::Mutex
      tx_mutex_;  ///< 保护 TX 槽位 pending 区互斥锁 Mutex protecting TX pending buffers
  LibXR::Semaphore tx_sem_;  ///< 发送线程唤醒信号量 TX worker wakeup semaphore
  LibXR::Semaphore rx_sem_;  ///< 接收线程唤醒信号量 RX worker wakeup semaphore
  LibXR::Thread rx_thread_;  ///< 接收重组线程 RX reassembly thread
  LibXR::Thread tx_thread_;  ///< 发送分片线程 TX fragmentation thread

  std::atomic<uint32_t> rx_head_{0U};  ///< 接收环形队列写指针 RX ring write index
  std::atomic<uint32_t> rx_tail_{0U};  ///< 接收环形队列读指针 RX ring read index
  std::atomic<bool> has_valid_rx_{
      false};  ///< 是否曾成功交付过接收包 Whether any valid RX packet was delivered
  std::atomic<uint32_t> last_valid_rx_ms_{
      0U};  ///< 最近有效交付的毫秒时间戳 Last valid RX delivery timestamp (ms)

  std::atomic<uint32_t> tx_packet_cnt_{
      0U};  ///< 成功发完的完整包计数 Completed TX packet counter
  std::atomic<uint32_t> tx_drop_cnt_{
      0U};  ///< 发送回调阶段丢包计数 TX callback drop counter
  std::atomic<uint32_t> tx_overwrite_cnt_{
      0U};  ///< 待发缓冲未发出即被覆盖次数 Pending buffer overwrite counter
  std::atomic<uint32_t> tx_full_cnt_{
      0U};  ///< FDCAN 发送邮箱满次数 FDCAN TX queue full counter
  std::atomic<uint32_t> tx_timeout_cnt_{
      0U};  ///< 发送陈旧超时放弃次数 TX stale timeout counter
  std::atomic<uint32_t> rx_packet_cnt_{
      0U};  ///< 成功重组并交付的包计数 Verified RX packet delivery counter
  std::atomic<uint32_t> rx_overflow_cnt_{
      0U};  ///< 接收环形队列溢出丢弃次数 RX ring overflow counter
  std::atomic<uint32_t> rx_drop_cnt_{
      0U};  ///< 接收校验或分片异常丢弃计数 RX validation/chunk drop counter
  std::atomic<uint32_t> rx_timeout_cnt_{
      0U};  ///< 接收分片重组超时计数 RX reassembly timeout counter
};

/**
 * @brief 返回 `AxiStorage` 占用的静态 AXI SRAM 字节数。
 *        Return the static AXI SRAM byte size of `AxiStorage`.
 *
 * @return `sizeof(AxiStorage)` 字节数。
 *         Byte size of `AxiStorage`.
 */
inline constexpr size_t SharedTopicFDCAN::AxiStorageBytes() { return sizeof(AxiStorage); }
