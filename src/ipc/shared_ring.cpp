#include <lfrb/ipc/shared_ring.hpp>

#include <algorithm>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>

namespace lfrb::ipc {
namespace {

constexpr std::uint64_t alignment = 8;

std::uint64_t align_record(std::uint32_t payload_bytes) {
	const auto raw = static_cast<std::uint64_t>(sizeof(RecordHeader)) + payload_bytes;
	if (raw > std::numeric_limits<std::uint64_t>::max() - (alignment - 1)) {
		throw std::length_error("Frame size overflows the shared-ring format.");
	}
	return (raw + alignment - 1) & ~(alignment - 1);
}

std::uint64_t load_index(const std::uint64_t& index,
						 std::memory_order order = std::memory_order_acquire) noexcept {
	return std::atomic_ref<std::uint64_t>(
		const_cast<std::uint64_t&>(index)).load(order);
}

void store_index(std::uint64_t& index, std::uint64_t value,
				 std::memory_order order = std::memory_order_release) noexcept {
	std::atomic_ref<std::uint64_t>(index).store(value, order);
}

bool claim_pid(std::uint32_t& slot, std::uint64_t& heartbeat,
			   bool already_registered, std::uint64_t recovery_after_ns) {
	if (already_registered) {
		return false;
	}
	const auto pid = current_process_id();
	auto reference = std::atomic_ref<std::uint32_t>(slot);
	std::uint32_t expected = 0;
	if (reference.compare_exchange_strong(expected, pid,
			std::memory_order_acq_rel, std::memory_order_acquire)) {
		store_index(heartbeat, monotonic_time_ns());
		return true;
	}
	if (expected == pid || recovery_after_ns == 0) {
		return false;
	}

	const auto last_heartbeat = load_index(heartbeat);
	const auto now = monotonic_time_ns();
	if (last_heartbeat == 0 || now < last_heartbeat ||
		now - last_heartbeat < recovery_after_ns || process_is_alive(expected)) {
		return false;
	}

	auto dead_pid = expected;
	if (!reference.compare_exchange_strong(dead_pid, pid,
			std::memory_order_acq_rel, std::memory_order_acquire)) {
		return false;
	}
	store_index(heartbeat, now);
	return true;
}

PeerHealth inspect_peer(const std::uint32_t& pid_field,
					   const std::uint64_t& heartbeat_field,
					   std::uint64_t stale_after_ns) noexcept {
	PeerHealth result;
	result.pid = std::atomic_ref<std::uint32_t>(
				 const_cast<std::uint32_t&>(pid_field))
				 .load(std::memory_order_acquire);
	const auto heartbeat = load_index(heartbeat_field);
	const auto now = monotonic_time_ns();
	if (heartbeat != 0 && now >= heartbeat) {
		result.heartbeat_age_ns = now - heartbeat;
		result.heartbeat_stale = result.heartbeat_age_ns >= stale_after_ns;
	}
	result.process_alive = process_is_alive(result.pid);
	return result;
}

void update_max(std::uint64_t& target, std::uint64_t candidate) noexcept {
	std::atomic_ref<std::uint64_t> reference(target);
	auto current = reference.load(std::memory_order_relaxed);
	while (current < candidate &&
		   !reference.compare_exchange_weak(current, candidate,
			   std::memory_order_relaxed, std::memory_order_relaxed)) {
	}
}

} // namespace

SharedRing::SharedRing(ShmRegion&& region) noexcept : region_(std::move(region)) {
	if (region_) {
		control_ = reinterpret_cast<SharedControlBlock*>(region_.data());
		capacity_ = control_->ring_capacity_bytes;
		storage_ = region_.data() + control_->data_offset;
		cached_tail_ = load_index(control_->tail, std::memory_order_relaxed);
	}
}

SharedRing SharedRing::create(std::string_view name, std::uint64_t capacity_bytes) {
	return SharedRing(ShmRegion::create(name, capacity_bytes));
}

SharedRing SharedRing::open(std::string_view name, bool read_only) {
	return SharedRing(ShmRegion::open(name, read_only));
}

SharedRing::SharedRing(SharedRing&& other) noexcept
	: region_(std::move(other.region_)),
	  capacity_(std::exchange(other.capacity_, 0)),
	  cached_tail_(std::exchange(other.cached_tail_, 0)),
	  pending_generation_(std::exchange(other.pending_generation_, 0)),
	  active_generation_(std::exchange(other.active_generation_, 0)),
	  reservation_active_(std::exchange(other.reservation_active_, false)),
	  producer_registered_(std::exchange(other.producer_registered_, false)),
	  consumer_registered_(std::exchange(other.consumer_registered_, false)),
	  producer_operations_(std::exchange(other.producer_operations_, 0)),
	  consumer_operations_(std::exchange(other.consumer_operations_, 0)) {
	if (region_) {
		control_ = reinterpret_cast<SharedControlBlock*>(region_.data());
		storage_ = region_.data() + control_->data_offset;
	}
	other.control_ = nullptr;
	other.storage_ = nullptr;
}

SharedRing& SharedRing::operator=(SharedRing&& other) noexcept {
	if (this != &other) {
		this->~SharedRing();
		new (this) SharedRing(std::move(other));
	}
	return *this;
}

SharedRing::~SharedRing() noexcept {
	if (control_ == nullptr || region_.read_only()) {
		return;
	}
	const auto pid = current_process_id();
	if (producer_registered_) {
		auto expected = pid;
		std::atomic_ref<std::uint32_t>(control_->producer_pid)
			.compare_exchange_strong(expected, 0, std::memory_order_release,
									 std::memory_order_relaxed);
	}
	if (consumer_registered_) {
		auto expected = pid;
		std::atomic_ref<std::uint32_t>(control_->consumer_pid)
			.compare_exchange_strong(expected, 0, std::memory_order_release,
									 std::memory_order_relaxed);
	}
}

void SharedRing::ensure_writable() const {
	if (!region_) {
		throw std::logic_error("Shared ring is not open.");
	}
	if (region_.read_only()) {
		throw std::logic_error("Shared ring was opened read-only.");
	}
}

bool SharedRing::register_producer(std::uint64_t recovery_after_ns) {
	ensure_writable();
	if (producer_registered_) {
		return false;
	}
	producer_registered_ = claim_pid(control_->producer_pid,
		control_->producer_heartbeat_ns, false, recovery_after_ns);
	if (producer_registered_) {
		std::atomic_ref<std::uint32_t>(control_->producer_waiting)
			.store(0, std::memory_order_relaxed);
	}
	return producer_registered_;
}

bool SharedRing::register_consumer(std::uint64_t recovery_after_ns) {
	ensure_writable();
	if (consumer_registered_) {
		return false;
	}
	consumer_registered_ = claim_pid(control_->consumer_pid,
		control_->consumer_heartbeat_ns, false, recovery_after_ns);
	if (consumer_registered_) {
		std::atomic_ref<std::uint32_t>(control_->consumer_waiting)
			.store(0, std::memory_order_relaxed);
	}
	return consumer_registered_;
}

PeerHealth SharedRing::producer_health(std::uint64_t stale_after_ns) const noexcept {
	if (control_ == nullptr) {
		return {};
	}
	return inspect_peer(control_->producer_pid, control_->producer_heartbeat_ns,
						stale_after_ns);
}

PeerHealth SharedRing::consumer_health(std::uint64_t stale_after_ns) const noexcept {
	if (control_ == nullptr) {
		return {};
	}
	return inspect_peer(control_->consumer_pid, control_->consumer_heartbeat_ns,
						stale_after_ns);
}

std::optional<Reservation> SharedRing::try_reserve(std::uint32_t payload_bytes,
													std::uint16_t type_id) {
	ensure_writable();
	if (!producer_registered_) {
		throw std::logic_error("Register the producer before reserving frames.");
	}
	if (reservation_active_) {
		throw std::logic_error("Commit or discard the outstanding reservation first.");
	}
	if (payload_bytes == 0) {
		throw std::invalid_argument("Zero-length data frames are reserved for wrap markers.");
	}
	if (payload_bytes > capacity_ - sizeof(RecordHeader)) {
		throw std::length_error("Frame is larger than the shared ring.");
	}

	const auto record_size = align_record(payload_bytes);
	if (record_size > capacity_) {
		throw std::length_error("Aligned frame size exceeds the shared-ring capacity.");
	}
	const auto head = load_index(control_->head, std::memory_order_relaxed);
	auto tail = cached_tail_;
	auto physical_offset = head & (capacity_ - 1);
	auto remaining = capacity_ - physical_offset;
	auto padding = remaining < record_size ? remaining : 0;
	auto required = padding + record_size;

	if (head - tail > capacity_ || capacity_ - (head - tail) < required) {
		tail = load_index(control_->tail);
		cached_tail_ = tail;
		if (head - tail > capacity_ || capacity_ - (head - tail) < required) {
			std::atomic_ref<std::uint64_t>(control_->dropped_messages)
				.fetch_add(1, std::memory_order_relaxed);
			return std::nullopt;
		}
	}

	if (padding >= sizeof(RecordHeader)) {
		auto* marker = reinterpret_cast<RecordHeader*>(storage_ + physical_offset);
		marker->payload_len = 0;
		marker->msg_type_id = 0;
		marker->flags = record_flag_committed | record_flag_padding;
		marker->timestamp_ns = monotonic_time_ns();
	}

	const auto record_offset = head + padding;
	physical_offset = record_offset & (capacity_ - 1);
	auto* header = reinterpret_cast<RecordHeader*>(storage_ + physical_offset);
	header->payload_len = payload_bytes;
	header->msg_type_id = type_id;
	header->flags = 0;
	header->timestamp_ns = monotonic_time_ns();

	Reservation reservation;
	reservation.payload_ = reinterpret_cast<std::byte*>(header) + sizeof(RecordHeader);
	reservation.record_offset_ = record_offset;
	reservation.reserved_bytes_ = payload_bytes;
	reservation.type_id_ = type_id;
	reservation.generation_ = ++pending_generation_;
	active_generation_ = reservation.generation_;
	reservation_active_ = true;
	return reservation;
}

void SharedRing::commit(Reservation&& reservation, std::uint32_t actual_bytes) {
	ensure_writable();
	if (!producer_registered_) {
		throw std::logic_error("Register the producer before committing frames.");
	}
	if (!reservation_active_ || !reservation ||
		reservation.generation_ != active_generation_ || actual_bytes == 0 ||
		actual_bytes > reservation.reserved_bytes_) {
		throw std::invalid_argument("Invalid or stale frame reservation.");
	}

	auto* header = reinterpret_cast<RecordHeader*>(
		reservation.payload_ - sizeof(RecordHeader));
	header->payload_len = actual_bytes;
	header->flags = record_flag_committed;
	const auto end = reservation.record_offset_ + align_record(actual_bytes);
	const auto tail = load_index(control_->tail, std::memory_order_acquire);
	store_index(control_->head, end);
	update_max(control_->high_water_bytes, end - tail);
	reservation_active_ = false;
	active_generation_ = 0;
	++producer_operations_;
	if ((producer_operations_ & 1023U) == 0) {
		update_heartbeat(true);
	}
	HybridWait::notify_one(
		std::atomic_ref<std::uint32_t>(control_->consumer_waiting),
		[this] { region_.notify_event(true); });
}

void SharedRing::cancel(Reservation&& reservation) {
	ensure_writable();
	if (!reservation_active_ || !reservation ||
		reservation.generation_ != active_generation_) {
		throw std::invalid_argument("Invalid or stale frame reservation.");
	}
	reservation_active_ = false;
	active_generation_ = 0;
}

std::optional<FrameView> SharedRing::peek_at(std::uint64_t& cursor,
											 std::uint64_t head,
											 bool& skipped_padding) const {
	skipped_padding = false;
	while (cursor != head) {
		if (head - cursor > capacity_) {
			throw std::runtime_error("Shared ring indices violate the capacity invariant.");
		}
		const auto physical = cursor & (capacity_ - 1);
		const auto contiguous = capacity_ - physical;
		if (contiguous < sizeof(RecordHeader)) {
			cursor += contiguous;
			skipped_padding = true;
			continue;
		}
		if (head - cursor < sizeof(RecordHeader)) {
			return std::nullopt;
		}

		const auto* header = reinterpret_cast<const RecordHeader*>(storage_ + physical);
		const auto flags = header->flags;
		const auto payload_bytes = header->payload_len;
		if ((flags & record_flag_padding) != 0) {
			if (payload_bytes != 0 || contiguous < sizeof(RecordHeader)) {
				throw std::runtime_error("Malformed wrap-padding record in shared ring.");
			}
			cursor += contiguous;
			skipped_padding = true;
			continue;
		}
		if ((flags & record_flag_committed) == 0 || payload_bytes == 0) {
			throw std::runtime_error("Uncommitted or malformed frame at offset " +
				std::to_string(cursor) + " (head " + std::to_string(head) +
				", flags " + std::to_string(flags) + ", length " +
				std::to_string(payload_bytes) + ").");
		}
		const auto frame_bytes = align_record(payload_bytes);
		if (frame_bytes > contiguous || frame_bytes > head - cursor) {
			throw std::runtime_error("Frame length exceeds published shared-ring data.");
		}

		FrameView frame;
		frame.payload = {storage_ + physical + sizeof(RecordHeader), payload_bytes};
		frame.timestamp_ns = header->timestamp_ns;
		frame.record_offset = cursor;
		frame.next_offset = cursor + frame_bytes;
		frame.type_id = header->msg_type_id;
		return frame;
	}
	return std::nullopt;
}

std::optional<FrameView> SharedRing::try_peek() {
	ensure_writable();
	if (!consumer_registered_) {
		throw std::logic_error("Register the consumer before reading frames.");
	}
	auto cursor = load_index(control_->tail, std::memory_order_relaxed);
	const auto head = load_index(control_->head);
	bool skipped = false;
	auto frame = peek_at(cursor, head, skipped);
	if (skipped) {
		store_index(control_->tail, cursor);
		HybridWait::notify_one(
			std::atomic_ref<std::uint32_t>(control_->producer_waiting),
			[this] { region_.notify_event(false); });
	}
	return frame;
}

void SharedRing::consume(const FrameView& frame) {
	ensure_writable();
	if (!consumer_registered_) {
		throw std::logic_error("Register the consumer before retiring frames.");
	}
	const auto tail = load_index(control_->tail, std::memory_order_relaxed);
	const auto consumed_bytes = frame.next_offset - tail;
	if (frame.record_offset != tail || consumed_bytes == 0 ||
		consumed_bytes > capacity_) {
		throw std::invalid_argument("Frame is stale or does not belong to this consumer cursor.");
	}
	store_index(control_->tail, frame.next_offset);
	++consumer_operations_;
	if ((consumer_operations_ & 1023U) == 0) {
		update_heartbeat(false);
	}
	HybridWait::notify_one(
		std::atomic_ref<std::uint32_t>(control_->producer_waiting),
		[this] { region_.notify_event(false); });
}

std::optional<FrameView> SharedRing::try_tap_next(std::uint64_t& cursor,
												  bool& overrun) const {
	if (!region_) {
		throw std::logic_error("Shared ring is not open.");
	}
	const auto head = load_index(control_->head);
	if (head - cursor > capacity_) {
		cursor = head - capacity_;
		overrun = true;
	}

	const auto now = monotonic_time_ns();
	while (cursor != head) {
		const auto physical = cursor & (capacity_ - 1);
		const auto contiguous = capacity_ - physical;
		if (contiguous < sizeof(RecordHeader)) {
			cursor += contiguous;
			continue;
		}
		if (head - cursor < sizeof(RecordHeader)) {
			return std::nullopt;
		}

		const auto* header = reinterpret_cast<const RecordHeader*>(storage_ + physical);
		const auto flags = header->flags;
		if ((flags & record_flag_padding) != 0 && header->payload_len == 0) {
			cursor += contiguous;
			continue;
		}
		const auto payload_bytes = header->payload_len;
		const auto frame_bytes = payload_bytes == 0 ? 0 : align_record(payload_bytes);
		if ((flags & record_flag_committed) != 0 && payload_bytes != 0 &&
			frame_bytes <= contiguous && frame_bytes <= head - cursor &&
			header->timestamp_ns != 0 && header->timestamp_ns <= now) {
			FrameView frame;
			frame.payload = {storage_ + physical + sizeof(RecordHeader), payload_bytes};
			frame.timestamp_ns = header->timestamp_ns;
			frame.record_offset = cursor;
			frame.next_offset = cursor + frame_bytes;
			frame.type_id = header->msg_type_id;
			cursor = frame.next_offset;
			return frame;
		}
		cursor += alignment;
	}
	return std::nullopt;
}

std::uint64_t SharedRing::capacity_bytes() const noexcept { return capacity_; }
std::uint64_t SharedRing::head_offset() const noexcept {
	return control_ == nullptr ? 0 : load_index(control_->head);
}
std::uint64_t SharedRing::tail_offset() const noexcept {
	return control_ == nullptr ? 0 : load_index(control_->tail);
}
std::uint64_t SharedRing::queued_bytes() const noexcept {
	const auto head = head_offset();
	const auto tail = tail_offset();
	const auto distance = head - tail;
	return distance <= capacity_ ? distance : 0;
}
std::uint64_t SharedRing::dropped_messages() const noexcept {
	return control_ == nullptr ? 0 : load_index(control_->dropped_messages,
												 std::memory_order_relaxed);
}
std::uint64_t SharedRing::high_water_bytes() const noexcept {
	return control_ == nullptr ? 0 : load_index(control_->high_water_bytes,
												std::memory_order_relaxed);
}

void SharedRing::wait_for_data(const HybridWait& wait) const {
	ensure_writable();
	if (!consumer_registered_) {
		throw std::logic_error("Register the consumer before waiting for data.");
	}
	const auto head = load_index(control_->head, std::memory_order_acquire);
	const auto tail = load_index(control_->tail, std::memory_order_relaxed);
	if (head == tail) {
		wait.wait(std::atomic_ref<std::uint64_t>(control_->head), head,
				  std::atomic_ref<std::uint32_t>(control_->consumer_waiting),
				  [this] { region_.wait_for_event(true); });
	}
}

void SharedRing::wait_for_space(std::uint32_t payload_bytes,
								const HybridWait& wait) const {
	ensure_writable();
	if (!producer_registered_) {
		throw std::logic_error("Register the producer before waiting for space.");
	}
	if (payload_bytes == 0 || payload_bytes > capacity_ - sizeof(RecordHeader)) {
		throw std::invalid_argument("Requested frame size is outside the ring capacity.");
	}
	const auto record_size = align_record(payload_bytes);
	if (record_size > capacity_) {
		throw std::invalid_argument("Aligned frame size exceeds the ring capacity.");
	}
	const auto head = load_index(control_->head, std::memory_order_relaxed);
	const auto tail = load_index(control_->tail, std::memory_order_acquire);
	const auto physical = head & (capacity_ - 1);
	const auto remaining = capacity_ - physical;
	const auto padding = remaining < record_size ? remaining : 0;
	const auto required = padding + record_size;
	if (head - tail > capacity_ || capacity_ - (head - tail) < required) {
		wait.wait(std::atomic_ref<std::uint64_t>(control_->tail), tail,
				  std::atomic_ref<std::uint32_t>(control_->producer_waiting),
				  [this] { region_.wait_for_event(false); });
	}
}

void SharedRing::update_heartbeat(bool producer) noexcept {
	if (control_ == nullptr || region_.read_only()) {
		return;
	}
	auto& target = producer ? control_->producer_heartbeat_ns
							: control_->consumer_heartbeat_ns;
	store_index(target, monotonic_time_ns(), std::memory_order_relaxed);
}

} // namespace lfrb::ipc
