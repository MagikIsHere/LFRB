#include <lfrb/spsc_ring_buffer.hpp>

#include <array>
#include <atomic>
#include <cstdint>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

namespace {

void require(bool condition, const char* message) {
	if (!condition) {
		throw std::runtime_error(message);
	}
}

struct Tracked {
	static inline int alive = 0;
	std::string value;

	explicit Tracked(std::string text) : value(std::move(text)) { ++alive; }
	Tracked(Tracked&& other) noexcept : value(std::move(other.value)) { ++alive; }
	Tracked(const Tracked&) = delete;
	Tracked& operator=(const Tracked&) = delete;
	~Tracked() noexcept { --alive; }
};

struct ThrowsOnce {
	static inline bool should_throw = true;
	int value;

	explicit ThrowsOnce(int number) : value(number) {
		if (should_throw) {
			should_throw = false;
			throw std::runtime_error("intentional construction failure");
		}
	}
	ThrowsOnce(ThrowsOnce&&) noexcept = default;
};

void test_empty_full_and_wraparound() {
	lfrb::SpscRingBuffer<int, 4> queue;
	require(queue.empty(), "new queue should be empty");
	require(!queue.try_pop(), "empty pop should fail");
	require(queue.is_lock_free(), "64-bit index atomics should be lock-free");

	for (int value = 0; value < 4; ++value) {
		require(queue.try_push(value), "queue should accept its capacity");
	}
	require(queue.full(), "queue should report full");
	require(!queue.try_push(5), "full queue should reject a value");

	for (int value = 0; value < 4; ++value) {
		auto result = queue.try_pop();
		require(result && *result == value, "values should remain FIFO");
	}
	require(queue.empty(), "queue should be empty after draining");

	for (int cycle = 0; cycle < 20; ++cycle) {
		require(queue.try_push(cycle), "wrapped queue should accept a value");
		auto result = queue.try_pop();
		require(result && *result == cycle, "wrapped queue should preserve FIFO");
	}
}

void test_nontrivial_and_move_only_values() {
	{
		lfrb::SpscRingBuffer<Tracked, 4> queue;
		require(queue.try_emplace("first"), "emplace should succeed");
		require(queue.try_emplace("second"), "second emplace should succeed");
		auto value = queue.try_pop();
		require(value && value->value == "first", "nontrivial values should move out");
		require(Tracked::alive == 2, "slot and returned value lifetimes should be balanced");
	}
	require(Tracked::alive == 0, "queue destruction should destroy unread values");

	lfrb::SpscRingBuffer<std::unique_ptr<int>, 2> queue;
	require(queue.try_push(std::make_unique<int>(42)), "move-only value should enqueue");
	auto value = queue.try_pop();
	require(value && **value == 42, "move-only value should dequeue intact");
}

void test_construction_exception_does_not_publish() {
	lfrb::SpscRingBuffer<ThrowsOnce, 2> queue;
	try {
		static_cast<void>(queue.try_emplace(7));
		require(false, "first construction should throw");
	} catch (const std::runtime_error&) {
	}
	require(queue.empty(), "failed construction must not publish a slot");
	require(queue.try_emplace(9), "slot should be reusable after construction failure");
	auto result = queue.try_pop();
	require(result && result->value == 9, "reused slot should contain the next value");
}

void test_batch_operations_across_wraparound() {
	lfrb::SpscRingBuffer<std::uint32_t, 8> queue;
	const std::array<std::uint32_t, 6> initial{0, 1, 2, 3, 4, 5};
	require(queue.try_push_batch(initial) == initial.size(), "initial batch should fit");

	std::array<std::uint32_t, 4> first_out{};
	require(queue.try_pop_batch(first_out) == first_out.size(), "batch pop should succeed");
	require((first_out == std::array<std::uint32_t, 4>{0, 1, 2, 3}),
			"first batch should preserve order");

	const std::array<std::uint32_t, 8> next{6, 7, 8, 9, 10, 11, 12, 13};
	require(queue.try_push_batch(next) == 6, "batch push should stop at available capacity");

	std::array<std::uint32_t, 8> remaining{};
	require(queue.try_pop_batch(remaining) == 8, "wrapped batch should drain");
	require((remaining == std::array<std::uint32_t, 8>{4, 5, 6, 7, 8, 9, 10, 11}),
			"wrapped batches should preserve FIFO order");
	require(queue.empty(), "batch queue should be empty after draining");
}

void test_spsc_stress() {
	constexpr std::uint64_t message_count = 2'000'000;
	lfrb::SpscRingBuffer<std::uint64_t, 1024> queue;
	std::atomic<bool> failed{false};

	std::thread producer([&] {
		for (std::uint64_t value = 0; value < message_count; ++value) {
			while (!queue.try_push(value)) {
			}
		}
	});

	std::thread consumer([&] {
		for (std::uint64_t expected = 0; expected < message_count; ++expected) {
			auto value = queue.try_pop();
			while (!value) {
				value = queue.try_pop();
			}
			if (*value != expected) {
				failed.store(true, std::memory_order_relaxed);
			}
		}
	});

	producer.join();
	consumer.join();
	require(!failed.load(std::memory_order_relaxed),
			"concurrent transfer must preserve every value in order");
	require(queue.empty(), "stress queue should finish empty");
}

} // namespace

int main() {
	try {
		test_empty_full_and_wraparound();
		test_nontrivial_and_move_only_values();
		test_construction_exception_does_not_publish();
		test_batch_operations_across_wraparound();
		test_spsc_stress();
		std::cout << "All SPSC ring buffer tests passed.\n";
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "Test failure: " << error.what() << '\n';
		return 1;
	}
}
