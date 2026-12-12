#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace lfrb::ipc {

inline constexpr std::uint64_t shared_magic = 0x4C4652425F53484DULL;
inline constexpr std::uint32_t shared_abi_version = 0x00020000U;
inline constexpr std::uint32_t shared_header_size = 256U;
inline constexpr std::uint32_t shared_state_uninitialized = 0U;
inline constexpr std::uint32_t shared_state_ready = 1U;
inline constexpr std::uint32_t shared_state_faulted = 2U;
inline constexpr std::uint16_t record_flag_committed = 1U;
inline constexpr std::uint16_t record_flag_padding = 2U;

struct alignas(8) RecordHeader {
	std::uint32_t payload_len;
	std::uint16_t msg_type_id;
	std::uint16_t flags;
	std::uint64_t timestamp_ns;
};
static_assert(sizeof(RecordHeader) == 16);

struct alignas(64) SharedControlBlock {
	std::uint64_t magic;
	std::uint32_t abi_version;
	std::uint32_t header_size;
	std::uint64_t ring_capacity_bytes;
	std::uint64_t ring_mask;
	std::uint64_t data_offset;
	std::uint32_t state_flags;
	std::uint32_t crc32_header;
	std::byte metadata_padding[16];

	alignas(64) std::uint64_t head;
	std::uint64_t cached_tail;
	std::uint64_t producer_heartbeat_ns;
	std::uint64_t dropped_messages;
	std::uint32_t producer_pid;
	std::uint32_t producer_waiting;
	std::byte producer_padding[24];

	alignas(64) std::uint64_t tail;
	std::uint64_t cached_head;
	std::uint64_t consumer_heartbeat_ns;
	std::uint64_t high_water_bytes;
	std::uint32_t consumer_pid;
	std::uint32_t consumer_waiting;
	std::byte consumer_padding[24];

	alignas(64) std::uint64_t tap_tail;
	std::uint64_t tap_overruns;
	std::uint32_t tap_active;
	std::byte tap_padding[44];
};
static_assert(sizeof(SharedControlBlock) == shared_header_size);
static_assert(alignof(SharedControlBlock) == 64);
static_assert(offsetof(SharedControlBlock, head) == 64);
static_assert(offsetof(SharedControlBlock, tail) == 128);
static_assert(offsetof(SharedControlBlock, tap_tail) == 192);
static_assert(offsetof(SharedControlBlock, crc32_header) == 44);
static_assert(offsetof(SharedControlBlock, state_flags) == 40);
static_assert(std::atomic_ref<std::uint64_t>::is_always_lock_free,
	"Shared-memory index atomics must be lock-free.");
static_assert(std::atomic_ref<std::uint32_t>::is_always_lock_free,
	"Shared-memory role and wait-flag atomics must be lock-free.");

struct RegionMetadata {
	std::uint64_t capacity_bytes;
	std::uint64_t data_offset;
	std::uint32_t state;
	std::uint32_t abi_version;
};

[[nodiscard]] std::uint32_t crc32c(const void* data, std::size_t length) noexcept;
[[nodiscard]] std::uint32_t current_process_id() noexcept;
[[nodiscard]] std::uint64_t monotonic_time_ns() noexcept;
[[nodiscard]] bool process_is_alive(std::uint32_t pid) noexcept;
[[nodiscard]] bool is_power_of_two(std::uint64_t value) noexcept;

} // namespace lfrb::ipc
