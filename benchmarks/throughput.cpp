#include <lfrb/spsc_ring_buffer.hpp>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <queue>
#include <thread>

namespace {

using Clock = std::chrono::steady_clock;

void benchmark_ring(std::uint64_t count) {
	lfrb::SpscRingBuffer<std::uint64_t, 4096> queue;
	const auto start = Clock::now();

	std::thread producer([&] {
		for (std::uint64_t value = 0; value < count; ++value) {
			while (!queue.try_push(value)) {
			}
		}
	});
	std::thread consumer([&] {
		for (std::uint64_t value = 0; value < count; ++value) {
			while (!queue.try_pop()) {
			}
		}
	});

	producer.join();
	consumer.join();
	const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
	std::cout << "SPSC ring buffer: " << static_cast<std::uint64_t>(count / seconds)
			  << " messages/s (" << count << " messages, " << seconds << " s)\n";
}

void benchmark_mutex_queue(std::uint64_t count) {
	std::queue<std::uint64_t> queue;
	std::mutex mutex;
	const auto start = Clock::now();

	std::thread producer([&] {
		for (std::uint64_t value = 0; value < count; ++value) {
			std::lock_guard lock(mutex);
			queue.push(value);
		}
	});
	std::thread consumer([&] {
		for (std::uint64_t value = 0; value < count; ++value) {
			for (;;) {
				std::lock_guard lock(mutex);
				if (!queue.empty()) {
					queue.pop();
					break;
				}
				lfrb::detail::cpu_relax();
			}
		}
	});

	producer.join();
	consumer.join();
	const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
	std::cout << "Mutex + std::queue: " << static_cast<std::uint64_t>(count / seconds)
			  << " messages/s (" << count << " messages, " << seconds << " s)\n";
}

} // namespace

int main(int argc, char** argv) {
	std::uint64_t count = 2'000'000;
	if (argc > 1) {
		char* end = nullptr;
		const auto parsed = std::strtoull(argv[1], &end, 10);
		if (end == argv[1] || *end != '\0' || parsed == 0) {
			std::cerr << "Usage: lfrb_benchmark [positive-message-count]\n";
			return 2;
		}
		count = parsed;
	}

	std::cout << "Two-thread SPSC throughput comparison (informational; results depend on hardware).\n";
	benchmark_ring(count);
	benchmark_mutex_queue(count);
	return 0;
}
