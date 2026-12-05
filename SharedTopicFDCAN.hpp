#pragma once

// clang-format off
/* === MODULE MANIFEST V2 ===
module_description: 基于 CAN-FD 槽池乱序重组的多 Topic 跨板通信模块 / CAN-FD slot-pool multi-Topic cross-board bridge with out-of-order reassembly
depends: []
=== END MANIFEST === */
// clang-format on

#include <atomic>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <new>

#include "can.hpp"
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
 * 11-bit CAN ID 布局: `base_id | (slot_id << 3) | chunk_idx`
 * 每片首字节元头: `((slot_seq & 0x1F) << 3) | ((total_chunks - 1) & 0x07)`
 */
class SharedTopicFDCAN
{
 public:
  static constexpr size_t SLOT_COUNT = 8U;
  static constexpr size_t MAX_CHUNKS = 4U;
  static constexpr size_t CHUNK_PAYLOAD_BYTES = 63U;
  static constexpr size_t MAX_FRAME_BYTES = MAX_CHUNKS * CHUNK_PAYLOAD_BYTES;  // 252 B
  static constexpr size_t RX_QUEUE_CAPACITY = 64U;
  static constexpr size_t AxiStorageBytes();

  /// 接收端 Topic 配置 / RX Topic configuration
  struct TopicConfig
  {
    const char* name;
    const char* domain = "libxr_def_domain";

    TopicConfig(const char* name) : name(name) {}
    TopicConfig(const char* name, const char* domain) : name(name), domain(domain) {}
  };

  /// 发送端固定槽位绑定配置 / TX fixed-slot Topic configuration
  struct SlotTopicConfig
  {
    const char* name;
    uint8_t slot_id;
    uint32_t min_period_ms = 0U;
    const char* domain = "libxr_def_domain";

    SlotTopicConfig(const char* name, uint8_t slot_id, uint32_t min_period_ms = 0U)
        : name(name), slot_id(slot_id), min_period_ms(min_period_ms)
    {
    }

    SlotTopicConfig(const char* name, uint8_t slot_id, uint32_t min_period_ms,
                    const char* domain)
        : name(name), slot_id(slot_id), min_period_ms(min_period_ms), domain(domain)
    {
    }
  };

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
        cmd_name_(new char[sizeof("shared_fdcan:") + std::strlen(name)]),
        cmd_file_((std::strcpy(cmd_name_, "shared_fdcan:"),
                   std::strcpy(cmd_name_ + std::strlen("shared_fdcan:"), name),
                   LibXR::RamFS::CreateFile(cmd_name_, CommandFunc, this))),
        storage_(AcquireStorage())
  {
    ASSERT((tx_base_id_ & 0x3FU) == 0U);
    ASSERT((rx_base_id_ & 0x3FU) == 0U);
    ASSERT(tx_base_id_ != rx_base_id_);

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
      ASSERT(topic->data_.payload_size + LibXR::Topic::PACK_BASE_SIZE <= MAX_FRAME_BYTES);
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
          topic_handle->data_.payload_size + LibXR::Topic::PACK_BASE_SIZE;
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
        { self->OnFdRx(in_isr, pack); },
        this);
    fdcan_->Register(rx_cb, LibXR::FDCAN::Type::STANDARD,
                     LibXR::FDCAN::FilterMode::ID_RANGE, rx_base_id_,
                     rx_base_id_ + 0x3FU);

    ramfs.Add(cmd_file_);

    rx_thread_.Create<SharedTopicFDCAN*>(this, RxThread, "fdcan_rx", 2048,
                                          LibXR::Thread::Priority::HIGH);
    tx_thread_.Create<SharedTopicFDCAN*>(this, TxThread, "fdcan_tx", 2048,
                                          LibXR::Thread::Priority::HIGH);
  }

  /// 查询最近一次成功接收并校验交付包的年龄（ms）；未曾收到返回 UINT32_MAX
  uint32_t GetLastValidRxAgeMs() const
  {
    const uint32_t last_ms = last_valid_rx_ms_.load(std::memory_order_acquire);
    if (!has_valid_rx_.load(std::memory_order_acquire))
    {
      return UINT32_MAX;
    }
    return static_cast<uint32_t>(LibXR::Timebase::GetMilliseconds()) - last_ms;
  }

  bool IsOnline(uint32_t timeout_ms = 100U) const
  {
    return GetLastValidRxAgeMs() <= timeout_ms;
  }

  void OnMonitor() {}

 private:
  struct CallbackInfo
  {
    SharedTopicFDCAN* self;
    LibXR::Topic::TopicHandle topic;
    uint8_t slot_id;
  };

  struct TxMailbox
  {
    bool configured = false;
    uint32_t min_period_ms = 0U;
    bool pending_valid = false;
    size_t pending_len = 0U;
    LibXR::MicrosecondTimestamp pending_stamp_us = 0U;
    uint32_t last_tx_ms = 0U;
    uint8_t pending_buf[MAX_FRAME_BYTES]{};

    bool inflight_active = false;
    uint8_t slot_seq = 0U;
    uint8_t total_chunks = 0U;
    uint8_t chunk_idx = 0U;
    size_t inflight_len = 0U;
    LibXR::MicrosecondTimestamp inflight_start_us = 0U;
    uint8_t inflight_buf[MAX_FRAME_BYTES]{};
  };

  struct RxSlotState
  {
    bool active = false;
    uint8_t seq = 0U;
    uint8_t total_chunks = 0U;
    uint8_t expected_mask = 0U;
    uint8_t rx_mask = 0U;
    uint8_t last_len = 0U;
    LibXR::MicrosecondTimestamp first_rx_us = 0U;
    uint8_t buf[MAX_FRAME_BYTES]{};
  };

  struct AxiStorage
  {
    LibXR::FDCAN::FDPack rx_ring[RX_QUEUE_CAPACITY]{};
    TxMailbox tx_slots[SLOT_COUNT]{};
    RxSlotState rx_slots[SLOT_COUNT]{};
  };

  static inline AxiStorage* AcquireStorage();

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

  void OnFdRx(bool in_isr, const LibXR::FDCAN::FDPack& pack)
  {
    if ((pack.type != LibXR::FDCAN::Type::STANDARD) || (pack.id < rx_base_id_) ||
        (pack.id > rx_base_id_ + 0x3FU) || (pack.len < 2U) || (pack.len > 64U))
    {
      return;
    }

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

  static void RxThread(SharedTopicFDCAN* self) { self->RunRxLoop(); }
  static void TxThread(SharedTopicFDCAN* self) { self->RunTxLoop(); }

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

  bool TryStartNextInflight(size_t slot_id, LibXR::MicrosecondTimestamp now_us,
                            uint32_t now_ms)
  {
    LibXR::Mutex::LockGuard lock(tx_mutex_);
    TxMailbox& slot = storage_->tx_slots[slot_id];
    if (!slot.configured || slot.inflight_active || !slot.pending_valid)
    {
      return false;
    }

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

  void RunTxLoop()
  {
    while (true)
    {
      static_cast<void>(tx_sem_.Wait(1));
      const auto now_us = LibXR::Timebase::GetMicroseconds();
      const uint32_t now_ms =
          static_cast<uint32_t>(static_cast<uint64_t>(now_us) / 1000ULL);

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
          pack.data[0] = static_cast<uint8_t>(
              ((slot.slot_seq & 0x1FU) << 3U) | ((slot.total_chunks - 1U) & 0x07U));
          std::memcpy(&pack.data[1], &slot.inflight_buf[offset], payload_len);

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

  static int CommandFunc(SharedTopicFDCAN* self, int argc, char** argv)
  {
    UNUSED(argc);
    UNUSED(argv);
    LibXR::STDIO::Printf<"online=%d age_ms=%lu tx=%lu rx=%lu tx_full=%lu tx_ovw=%lu "
                         "tx_to=%lu rx_ovf=%lu rx_drop=%lu rx_to=%lu\r\n">(
        self->IsOnline() ? 1 : 0,
        static_cast<unsigned long>(self->GetLastValidRxAgeMs()),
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

  LibXR::FDCAN* fdcan_;
  uint32_t tx_base_id_;
  uint32_t rx_base_id_;
  uint32_t stale_timeout_ms_;

  LibXR::Topic::Server server_;
  char* cmd_name_;
  LibXR::RamFS::File cmd_file_;
  AxiStorage* storage_;

  LibXR::Mutex tx_mutex_;
  LibXR::Semaphore tx_sem_;
  LibXR::Semaphore rx_sem_;
  LibXR::Thread rx_thread_;
  LibXR::Thread tx_thread_;

  std::atomic<uint32_t> rx_head_{0U};
  std::atomic<uint32_t> rx_tail_{0U};
  std::atomic<bool> has_valid_rx_{false};
  std::atomic<uint32_t> last_valid_rx_ms_{0U};

  std::atomic<uint32_t> tx_packet_cnt_{0U};
  std::atomic<uint32_t> tx_drop_cnt_{0U};
  std::atomic<uint32_t> tx_overwrite_cnt_{0U};
  std::atomic<uint32_t> tx_full_cnt_{0U};
  std::atomic<uint32_t> tx_timeout_cnt_{0U};
  std::atomic<uint32_t> rx_packet_cnt_{0U};
  std::atomic<uint32_t> rx_overflow_cnt_{0U};
  std::atomic<uint32_t> rx_drop_cnt_{0U};
  std::atomic<uint32_t> rx_timeout_cnt_{0U};
};

constexpr size_t SharedTopicFDCAN::AxiStorageBytes() { return sizeof(AxiStorage); }

namespace shared_topic_fdcan_detail
{
alignas(32) static uint8_t g_axi_storage_raw[SharedTopicFDCAN::AxiStorageBytes()]
    __attribute__((section(".axi_ram")));
static std::atomic<bool> g_axi_storage_claimed{false};
}  // namespace shared_topic_fdcan_detail

inline SharedTopicFDCAN::AxiStorage* SharedTopicFDCAN::AcquireStorage()
{
  bool expected = false;
  ASSERT(shared_topic_fdcan_detail::g_axi_storage_claimed.compare_exchange_strong(expected, true));
  return ::new (static_cast<void*>(shared_topic_fdcan_detail::g_axi_storage_raw)) AxiStorage{};
}
