#include <lfrb/ipc/shared_ring.hpp>

#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string_view>
#include <thread>

namespace {

bool parse_count(std::string_view text, std::uint64_t& value) {
	const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
	return result.ec == std::errc{} && result.ptr == text.data() + text.size() && value > 0;
}

void print_frame(const lfrb::ipc::FrameView& frame) {
	std::cout << "type=" << frame.type_id << " time_ns=" << frame.timestamp_ns
			  << " bytes=" << frame.payload.size() << " data=";
	const auto preview = frame.payload.size() < 32 ? frame.payload.size() : 32;
	for (std::size_t index = 0; index < preview; ++index) {
		std::cout << std::hex << std::setw(2) << std::setfill('0')
				  << std::to_integer<unsigned>(frame.payload[index]);
	}
	if (preview < frame.payload.size()) {
		std::cout << "...";
	}
	std::cout << std::dec << '\n';
}

} // namespace

int main(int argc, char** argv) {
	if (argc < 2 || argc > 4) {
		std::cerr << "Usage: lfrb-tap <shared-memory-name> [--follow] [record-count]\n";
		return 2;
	}
	bool follow = false;
	std::uint64_t limit = 100;
	for (int index = 2; index < argc; ++index) {
		if (std::string_view(argv[index]) == "--follow") {
			follow = true;
		} else if (!parse_count(argv[index], limit)) {
			std::cerr << "Invalid option or record count: " << argv[index] << '\n';
			return 2;
		}
	}

	try {
		auto ring = lfrb::ipc::SharedRing::open(argv[1], true);
		auto cursor = ring.head_offset() > ring.capacity_bytes()
			? ring.head_offset() - ring.capacity_bytes() : 0;
		std::uint64_t read_count = 0;
		bool overrun_reported = false;
		while (follow || read_count < limit) {
			bool overrun = false;
			if (auto frame = ring.try_tap_next(cursor, overrun)) {
				if (overrun && !overrun_reported) {
					std::cerr << "Tap overrun: older history was overwritten; resuming at oldest retained frame.\n";
					overrun_reported = true;
				}
				print_frame(*frame);
				++read_count;
				continue;
			}
			if (!follow) {
				break;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "lfrb-tap: " << error.what() << '\n';
		return 1;
	}
}
