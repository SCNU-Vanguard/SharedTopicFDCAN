#include "SharedTopicFDCAN.hpp"

#include <atomic>
#include <new>

#if (defined(__GNUC__) || defined(__clang__)) &&                             \
    (defined(STM32H723xx) || defined(STM32H743xx) || defined(STM32H750xx) || \
     defined(STM32H7))
#define SHARED_TOPIC_FDCAN_AXI_SECTION __attribute__((section(".axi_ram")))
#else
#define SHARED_TOPIC_FDCAN_AXI_SECTION
#endif

/**
 * @brief `SharedTopicFDCAN` 静态 AXI SRAM 存储区内部详情命名空间。
 *        Internal storage detail namespace for `SharedTopicFDCAN` static AXI SRAM.
 */
namespace shared_topic_fdcan_detail
{
alignas(32) static uint8_t g_axi_storage_raw
    [SharedTopicFDCAN::
         AxiStorageBytes()] SHARED_TOPIC_FDCAN_AXI_SECTION;  ///< 32 字节对齐的 AXI SRAM
                                                             ///< 原始静态缓冲区 32-byte
                                                             ///< aligned AXI SRAM backing
                                                             ///< buffer
static std::atomic<bool> g_axi_storage_claimed{
    false};  ///< 静态 AXI 存储区独占占用标志 Exclusive claim flag for static AXI storage
}  // namespace shared_topic_fdcan_detail

/**
 * @brief 独占认领静态 AXI SRAM 缓冲区并以 placement new 构造 `AxiStorage`。
 *        Exclusively claim the static AXI SRAM buffer and construct `AxiStorage` in
 *        place.
 *
 * @return 已初始化的 `AxiStorage` 实例指针。
 *         Pointer to the initialized `AxiStorage` instance.
 */
SharedTopicFDCAN::AxiStorage* SharedTopicFDCAN::AcquireStorage()
{
  bool expected = false;
  REQUIRE(shared_topic_fdcan_detail::g_axi_storage_claimed.compare_exchange_strong(
      expected, true));
  return ::new (static_cast<void*>(shared_topic_fdcan_detail::g_axi_storage_raw))
      AxiStorage{};
}
