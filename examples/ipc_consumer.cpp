#include <lfrb/ipc/shared_ring.hpp>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <thread>

int main(int argc, char** argv) {
	if (argc != 2) {
		std::cerr << "Usage: lfrb_ipc_consumer <name>\n";
		return 2;
	}
	try {
		constexpr std::uint64_t message_count = 100'000;
		auto ring = lfrb::ipc::SharedRing::open(argv[1]);
		if (!ring.register_consumer()) {
			std::cerr << "Could not register the consumer.\n";
			return 1;
		}
		for (std::uint64_t expected = 0; expected < message_count; ++expected) {
			auto frame = ring.try_peek();
			while (!frame) {
				ring.wait_for_data();
				frame = ring.try_peek();
			}
			if (frame->type_id != 1 || frame->payload.size() != sizeof(expected)) {
				throw std::runtime_error("Received a malformed message.");
			}
			std::uint64_t sequence = 0;
			std::memcpy(&sequence, frame->payload.data(), sizeof(sequence));
			if (sequence != expected) {
				throw std::runtime_error("Received messages out of order.");
			}
			ring.consume(*frame);
		}
		std::cout << "Consumed " << message_count << " frames in FIFO order.\n";
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "lfrb_ipc_consumer: " << error.what() << '\n';
		return 1;
	}
}
