#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#if defined(_MSC_VER)
#include <intrin.h>
#elif defined(__i386__) || defined(__x86_64__)
#include <immintrin.h>
#endif

namespace lfrb {

namespace detail {

inline void cpu_relax() noexcept {
#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
	_mm_pause();
#elif defined(_MSC_VER) && (defined(_M_ARM) || defined(_M_ARM64))
	__yield();
#elif defined(__i386__) || defined(__x86_64__)
	_mm_pause();
#elif defined(__aarch64__) || defined(__arm__)
	__asm__ __volatile__("yield" ::: "memory");
#else
	std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

} // namespace detail

/// A bounded, allocation-on-construction, single-producer/single-consumer FIFO.
/// The producer and consumer may each call their respective operations from one
/// thread only. Destroy the queue only after both threads have stopped.
template <class T, std::size_t Capacity>
class SpscRingBuffer final {
	static_assert(Capacity >= 2, "Capacity must be at least two.");
	static_assert((Capacity & (Capacity - 1)) == 0,
				  "Capacity must be a power of two.");
	static_assert(std::is_move_constructible_v<T>,
				  "Queued values must be move constructible.");
	static_assert(std::is_nothrow_destructible_v<T>,
				  "Queued values must have a non-throwing destructor.");
	static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
				  "This target must provide lock-free 64-bit atomics.");

	static constexpr std::size_t cache_line_size = 64;
	static constexpr std::uint64_t index_mask =
		static_cast<std::uint64_t>(Capacity - 1);

	struct alignas(cache_line_size) ProducerState {
		std::atomic<std::uint64_t> head{0};
		std::uint64_t cached_tail{0};
	};

	struct alignas(cache_line_size) ConsumerState {
		std::atomic<std::uint64_t> tail{0};
		std::uint64_t cached_head{0};
	};

	static_assert(sizeof(ProducerState) % cache_line_size == 0);
	static_assert(sizeof(ConsumerState) % cache_line_size == 0);

public:
	static constexpr std::size_t capacity() noexcept { return Capacity; }

	SpscRingBuffer() : slots_(allocator_.allocate(Capacity)) {}

	SpscRingBuffer(const SpscRingBuffer&) = delete;
	SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;
	SpscRingBuffer(SpscRingBuffer&&) = delete;
	SpscRingBuffer& operator=(SpscRingBuffer&&) = delete;

	~SpscRingBuffer() noexcept {
		const auto tail = consumer_.tail.load(std::memory_order_relaxed);
		const auto head = producer_.head.load(std::memory_order_relaxed);
		for (auto index = tail; index != head; ++index) {
			std::destroy_at(slots_ + (index & index_mask));
		}
		allocator_.deallocate(slots_, Capacity);
	}

	template <class... Args>
	[[nodiscard]] bool try_emplace(Args&&... args) {
		const auto head = producer_.head.load(std::memory_order_relaxed);
		auto tail = producer_.cached_tail;

		if (head - tail >= Capacity) {
			tail = consumer_.tail.load(std::memory_order_acquire);
			producer_.cached_tail = tail;
			if (head - tail >= Capacity) {
				detail::cpu_relax();
				return false;
			}
		}

		std::construct_at(slots_ + (head & index_mask),
						  std::forward<Args>(args)...);
		producer_.head.store(head + 1, std::memory_order_release);
		return true;
	}

	[[nodiscard]] bool try_push(const T& value)
		requires std::is_copy_constructible_v<T>
	{
		return try_emplace(value);
	}

	[[nodiscard]] bool try_push(T&& value) {
		return try_emplace(std::move(value));
	}

	/// Removes one value, or returns an empty optional if the queue is empty.
	[[nodiscard]] std::optional<T> try_pop() {
		const auto tail = consumer_.tail.load(std::memory_order_relaxed);
		auto head = consumer_.cached_head;

		if (head == tail) {
			head = producer_.head.load(std::memory_order_acquire);
			consumer_.cached_head = head;
			if (head == tail) {
				detail::cpu_relax();
				return std::nullopt;
			}
		}

		T* const slot = slots_ + (tail & index_mask);
		std::optional<T> result(std::in_place, std::move(*slot));
		std::destroy_at(slot);
		consumer_.tail.store(tail + 1, std::memory_order_release);
		return result;
	}

	/// Enqueues as many trivially copyable values as fit; returns the count.
	template <class U = T>
		requires(std::is_same_v<U, T> && std::is_trivially_copyable_v<U> &&
				 std::is_trivially_default_constructible_v<U>)
	[[nodiscard]] std::size_t try_push_batch(std::span<const T> values) {
		if (values.empty()) {
			return 0;
		}

		const auto head = producer_.head.load(std::memory_order_relaxed);
		auto tail = producer_.cached_tail;
		const auto requested = values.size() < Capacity ? values.size() : Capacity;
		if (head - tail >= Capacity ||
			Capacity - static_cast<std::size_t>(head - tail) < requested) {
			tail = consumer_.tail.load(std::memory_order_acquire);
			producer_.cached_tail = tail;
			if (head - tail >= Capacity) {
				detail::cpu_relax();
				return 0;
			}
		}

		const auto available = Capacity - static_cast<std::size_t>(head - tail);
		const auto count = values.size() < available ? values.size() : available;
		const auto offset = static_cast<std::size_t>(head & index_mask);
		const auto first = count < Capacity - offset ? count : Capacity - offset;
		std::memcpy(slots_ + offset, values.data(), first * sizeof(T));
		if (first < count) {
			std::memcpy(slots_, values.data() + first,
						(count - first) * sizeof(T));
		}
		producer_.head.store(head + count, std::memory_order_release);
		return count;
	}

	/// Dequeues up to output.size() trivially copyable values; returns the count.
	template <class U = T>
		requires(std::is_same_v<U, T> && std::is_trivially_copyable_v<U> &&
				 std::is_trivially_default_constructible_v<U>)
	[[nodiscard]] std::size_t try_pop_batch(std::span<T> output) {
		if (output.empty()) {
			return 0;
		}

		const auto tail = consumer_.tail.load(std::memory_order_relaxed);
		auto head = consumer_.cached_head;
		const auto requested = output.size() < Capacity ? output.size() : Capacity;
		if (head - tail < requested) {
			head = producer_.head.load(std::memory_order_acquire);
			consumer_.cached_head = head;
			if (head == tail) {
				detail::cpu_relax();
				return 0;
			}
		}

		const auto available = static_cast<std::size_t>(head - tail);
		const auto count = output.size() < available ? output.size() : available;
		const auto offset = static_cast<std::size_t>(tail & index_mask);
		const auto first = count < Capacity - offset ? count : Capacity - offset;
		std::memcpy(output.data(), slots_ + offset, first * sizeof(T));
		if (first < count) {
			std::memcpy(output.data() + first, slots_,
						(count - first) * sizeof(T));
		}
		for (std::size_t index = 0; index < count; ++index) {
			std::destroy_at(slots_ + ((tail + index) & index_mask));
		}
		consumer_.tail.store(tail + count, std::memory_order_release);
		return count;
	}

	/// Returns a bounded, approximate snapshot; concurrent updates may intervene.
	[[nodiscard]] std::size_t size() const noexcept {
		const auto head = producer_.head.load(std::memory_order_acquire);
		const auto tail = consumer_.tail.load(std::memory_order_acquire);
		const auto distance = head - tail;
		if (distance > Capacity) {
			return 0;
		}
		return static_cast<std::size_t>(distance);
	}

	[[nodiscard]] bool empty() const noexcept { return size() == 0; }
	[[nodiscard]] bool full() const noexcept { return size() == Capacity; }
	[[nodiscard]] bool is_lock_free() const noexcept {
		return producer_.head.is_lock_free() && consumer_.tail.is_lock_free();
	}

private:
	[[no_unique_address]] std::allocator<T> allocator_{};
	T* slots_;
	ProducerState producer_{};
	ConsumerState consumer_{};
};

} // namespace lfrb
