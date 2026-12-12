#pragma once

#include <lfrb/core/wait_strategy.hpp>
#include <lfrb/ipc/shared_layout.hpp>
#include <lfrb/ipc/shm_region.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>

namespace lfrb::ipc {

struct Reservation {
	[[nodiscard]] std::span<std::byte> payload() const noexcept {
		return {payload_, reserved_bytes_};
	}
	[[nodiscard]] std::uint16_t type_id() const noexcept { return type_id_; }
	[[nodiscard]] explicit operator bool() const noexcept { return payload_ != nullptr; }

private:
	friend class SharedRing;
	std::byte* payload_ = nullptr;
	std::uint64_t record_offset_ = 0;
	std::uint64_t generation_ = 0;
	std::uint32_t reserved_bytes_ = 0;
	std::uint16_t type_id_ = 0;
};

struct FrameView {
	std::span<const std::byte> payload;
	std::uint64_t timestamp_ns = 0;
	std::uint64_t record_offset = 0;
	std::uint64_t next_offset = 0;
	std::uint16_t type_id = 0;
};

struct PeerHealth {
	std::uint32_t pid = 0;
	std::uint64_t heartbeat_age_ns = 0;
	bool process_alive = false;
	bool heartbeat_stale = false;
};

/// One producer and one consumer may attach to a region. All persistent
/// references are byte offsets, so participants may map at different addresses.
class SharedRing final {
public:
	SharedRing() noexcept = default;
	SharedRing(const SharedRing&) = delete;
	SharedRing& operator=(const SharedRing&) = delete;
	SharedRing(SharedRing&& other) noexcept;
	SharedRing& operator=(SharedRing&& other) noexcept;
	~SharedRing() noexcept;

	[[nodiscard]] static SharedRing create(std::string_view name,
										   std::uint64_t capacity_bytes);
	[[nodiscard]] static SharedRing open(std::string_view name,
										 bool read_only = false);
	static void unlink(std::string_view name) { ShmRegion::unlink(name); }

	[[nodiscard]] bool register_producer(std::uint64_t recovery_after_ns = 0);
	[[nodiscard]] bool register_consumer(std::uint64_t recovery_after_ns = 0);
	[[nodiscard]] PeerHealth producer_health(
		std::uint64_t stale_after_ns = 5'000'000'000ULL) const noexcept;
	[[nodiscard]] PeerHealth consumer_health(
		std::uint64_t stale_after_ns = 5'000'000'000ULL) const noexcept;

	[[nodiscard]] std::optional<Reservation> try_reserve(
		std::uint32_t payload_bytes, std::uint16_t type_id);
	void commit(Reservation&& reservation, std::uint32_t actual_bytes);
	void cancel(Reservation&& reservation);
	[[nodiscard]] std::optional<FrameView> try_peek();
	void consume(const FrameView& frame);

	/// Read-only, best-effort historical/live tap. Advances only the caller's
	/// cursor; never writes tap state or changes producer/consumer indices.
	[[nodiscard]] std::optional<FrameView> try_tap_next(std::uint64_t& cursor,
														bool& overrun) const;

	[[nodiscard]] std::uint64_t capacity_bytes() const noexcept;
	[[nodiscard]] std::uint64_t head_offset() const noexcept;
	[[nodiscard]] std::uint64_t tail_offset() const noexcept;
	[[nodiscard]] std::uint64_t queued_bytes() const noexcept;
	[[nodiscard]] std::uint64_t dropped_messages() const noexcept;
	[[nodiscard]] std::uint64_t high_water_bytes() const noexcept;
	[[nodiscard]] bool read_only() const noexcept { return region_.read_only(); }
	[[nodiscard]] bool valid() const noexcept { return static_cast<bool>(region_); }

	void wait_for_data(const HybridWait& wait = HybridWait{}) const;
	void wait_for_space(std::uint32_t payload_bytes,
					const HybridWait& wait = HybridWait{}) const;

private:
	explicit SharedRing(ShmRegion&& region) noexcept;
	void ensure_writable() const;
	void update_heartbeat(bool producer) noexcept;
	[[nodiscard]] std::optional<FrameView> peek_at(std::uint64_t& cursor,
												   std::uint64_t head,
												   bool& skipped_padding) const;

	ShmRegion region_;
	SharedControlBlock* control_ = nullptr;
	std::byte* storage_ = nullptr;
	std::uint64_t capacity_ = 0;
	std::uint64_t cached_tail_ = 0;
	std::uint64_t pending_generation_ = 0;
	std::uint64_t active_generation_ = 0;
	bool reservation_active_ = false;
	bool producer_registered_ = false;
	bool consumer_registered_ = false;
	std::uint64_t producer_operations_ = 0;
	std::uint64_t consumer_operations_ = 0;
};

} // namespace lfrb::ipc
