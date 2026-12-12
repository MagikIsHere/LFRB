#include <lfrb/ipc/shared_ring.hpp>

#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string_view>
#include <thread>

namespace {

void print_status(const lfrb::ipc::SharedRing& ring) {
	const auto capacity = ring.capacity_bytes();
	const auto queued = ring.queued_bytes();
	const auto producer = ring.producer_health();
	const auto consumer = ring.consumer_health();
	const auto utilization = capacity == 0 ? 0.0
		: 100.0 * static_cast<double>(queued) / static_cast<double>(capacity);
	std::cout << "capacity_bytes=" << capacity << " queued_bytes=" << queued
			  << " utilization=" << std::fixed << std::setprecision(1)
			  << utilization << "% high_water_bytes=" << ring.high_water_bytes()
			  << " dropped=" << ring.dropped_messages()
			  << " head=" << ring.head_offset() << " tail=" << ring.tail_offset()
			  << " producer_pid=" << producer.pid
			  << " producer_alive=" << std::boolalpha << producer.process_alive
			  << " producer_heartbeat_age_ns=" << producer.heartbeat_age_ns
			  << " consumer_pid=" << consumer.pid
			  << " consumer_alive=" << consumer.process_alive
			  << " consumer_heartbeat_age_ns=" << consumer.heartbeat_age_ns << '\n';
}

} // namespace

int main(int argc, char** argv) {
	if (argc == 3 && std::string_view(argv[1]) == "--unlink") {
		try {
			lfrb::ipc::SharedRing::unlink(argv[2]);
			return 0;
		} catch (const std::exception& error) {
			std::cerr << "lfrb-stat: " << error.what() << '\n';
			return 1;
		}
	}
	if (argc < 2 || argc > 3 || (argc == 3 && std::string_view(argv[2]) != "--watch")) {
		std::cerr << "Usage: lfrb-stat <shared-memory-name> [--watch]\n"
				  << "       lfrb-stat --unlink <shared-memory-name> (POSIX)\n";
		return 2;
	}
	try {
		auto ring = lfrb::ipc::SharedRing::open(argv[1], true);
		do {
			print_status(ring);
			if (argc != 3) {
				break;
			}
			std::this_thread::sleep_for(std::chrono::seconds(1));
		} while (true);
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "lfrb-stat: " << error.what() << '\n';
		return 1;
	}
}
