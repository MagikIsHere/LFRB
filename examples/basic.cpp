#include <lfrb/spsc_ring_buffer.hpp>

#include <atomic>
#include <cstdint>
#include <iostream>
#include <thread>

struct MarketTick {
	std::uint64_t sequence;
	std::int64_t price_micros;
};

int main() {
	lfrb::SpscRingBuffer<MarketTick, 1024> ticks;
	constexpr std::uint64_t tick_count = 1'000'000;
	std::uint64_t consumed = 0;
	std::atomic<bool> order_valid{true};

	std::thread publisher([&] {
		for (std::uint64_t sequence = 0; sequence < tick_count; ++sequence) {
			const MarketTick tick{sequence, 100'000'000 + static_cast<std::int64_t>(sequence)};
			while (!ticks.try_push(tick)) {
			}
		}
	});

	std::thread subscriber([&] {
		for (std::uint64_t expected = 0; expected < tick_count; ++expected) {
			auto tick = ticks.try_pop();
			while (!tick) {
				tick = ticks.try_pop();
			}
			if (tick->sequence != expected) {
				order_valid.store(false, std::memory_order_relaxed);
			}
			++consumed;
		}
	});

	publisher.join();
	subscriber.join();
	if (!order_valid.load(std::memory_order_relaxed)) {
		std::cerr << "Out-of-order tick detected.\n";
		return 1;
	}
	std::cout << "Transferred " << consumed << " market ticks in FIFO order.\n";
	return consumed == tick_count ? 0 : 1;
}
