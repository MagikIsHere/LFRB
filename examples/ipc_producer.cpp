#include <lfrb/ipc/shared_ring.hpp>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <thread>
#include <utility>

int main(int argc, char** argv) {
	if (argc != 2) {
		std::cerr << "Usage: lfrb_ipc_producer <name>\n";
		return 2;
	}
	try {
		constexpr std::uint64_t message_count = 100'000;
		auto ring = lfrb::ipc::SharedRing::create(argv[1], 1U << 20U);
		if (!ring.register_producer()) {
			std::cerr << "Could not register the producer.\n";
			return 1;
		}
		while (ring.consumer_health().pid == 0) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		for (std::uint64_t sequence = 0; sequence < message_count;) {
			auto reservation = ring.try_reserve(sizeof(sequence), 1);
			if (!reservation) {
				ring.wait_for_space(sizeof(sequence));
				continue;
			}
			std::memcpy(reservation->payload().data(), &sequence, sizeof(sequence));
			ring.commit(std::move(*reservation), sizeof(sequence));
			++sequence;
		}
		std::cout << "Published " << message_count << " frames.\n";
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "lfrb_ipc_producer: " << error.what() << '\n';
		return 1;
	}
}
