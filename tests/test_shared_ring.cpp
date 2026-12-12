#include <lfrb/ipc/shared_ring.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <Windows.h>
#else
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {

void require(bool condition, const char* message) {
	if (!condition) {
		throw std::runtime_error(message);
	}
}

std::string test_name() {
	return "lfrb_test_" + std::to_string(lfrb::ipc::current_process_id());
}

void remove_region(const std::string& name) noexcept {
#if !defined(_WIN32)
	const auto native_name = !name.empty() && name.front() == '/' ? name : "/" + name;
	try {
		lfrb::ipc::SharedRing::unlink(native_name);
	} catch (const std::system_error& error) {
		std::cerr << "Shared-memory test cleanup failed: " << error.what() << '\n';
	}
#else
	static_cast<void>(name);
#endif
}

struct RegionCleanup {
	const std::string& name;
	~RegionCleanup() { remove_region(name); }
};

void test_crc32c_and_wire_layout() {
	constexpr char input[] = "123456789";
	require(lfrb::ipc::crc32c(input, sizeof(input) - 1) == 0xE3069283U,
			"CRC32C must match the standard check value");
	require(sizeof(lfrb::ipc::SharedControlBlock) == 256,
			"shared control block must remain exactly 256 bytes");
	require(offsetof(lfrb::ipc::SharedControlBlock, head) == 64 &&
				offsetof(lfrb::ipc::SharedControlBlock, tail) == 128 &&
				offsetof(lfrb::ipc::SharedControlBlock, tap_tail) == 192,
			"producer, consumer, and tap state must use separate cache lines");
}

void test_local_framing_cancel_and_read_only_tap() {
	const auto name = test_name() + "_frames";
	RegionCleanup cleanup{name};
#if defined(_WIN32)
	auto ring = lfrb::ipc::SharedRing::create(name, 4096);
#else
	auto ring = lfrb::ipc::SharedRing::create("/" + name, 4096);
#endif
	require(ring.register_producer(), "producer should claim an empty region");
	require(ring.register_consumer(), "consumer should claim an empty region");
	require(!ring.register_producer(), "producer role must not be claimed twice");

	auto cancelled = ring.try_reserve(64, 10);
	require(cancelled.has_value(), "valid reservation should succeed");
	ring.cancel(std::move(*cancelled));

	for (std::uint64_t sequence = 0; sequence < 200; ++sequence) {
		const auto actual_size = static_cast<std::uint32_t>(16 + sequence % 97);
		const auto reserved_size = actual_size + 13;
		auto reservation = ring.try_reserve(reserved_size, 42);
		while (!reservation) {
			auto previous = ring.try_peek();
			require(previous.has_value(), "a full test ring should contain a frame");
			ring.consume(*previous);
			reservation = ring.try_reserve(reserved_size, 42);
		}
		auto bytes = reservation->payload();
		std::memcpy(bytes.data(), &sequence, sizeof(sequence));
		std::fill(bytes.begin() + sizeof(sequence),
				  bytes.begin() + actual_size, static_cast<std::byte>(sequence & 0xFFU));
		ring.commit(std::move(*reservation), actual_size);

		auto frame = ring.try_peek();
		require(frame && frame->type_id == 42 && frame->payload.size() == actual_size,
				"committed frame metadata must match its actual payload");
		std::uint64_t received = 0;
		std::memcpy(&received, frame->payload.data(), sizeof(received));
		require(received == sequence, "framed FIFO sequence must remain intact");
		for (std::size_t index = sizeof(received); index < frame->payload.size(); ++index) {
			require(frame->payload[index] == static_cast<std::byte>(sequence & 0xFFU),
					"payload bytes must survive wraparound and reuse");
		}
		ring.consume(*frame);
	}

#if defined(_WIN32)
	auto tap = lfrb::ipc::SharedRing::open(name, true);
#else
	auto tap = lfrb::ipc::SharedRing::open("/" + name, true);
#endif
	bool overrun = false;
	std::uint64_t cursor = ring.head_offset() > ring.capacity_bytes()
		? ring.head_offset() - ring.capacity_bytes() : 0;
	const auto tail_before_tap = ring.tail_offset();
	const auto tapped = tap.try_tap_next(cursor, overrun);
	require(tapped.has_value(), "read-only tap should inspect retained history");
	require(!overrun, "cursor at oldest retained byte should not report an overrun");
	cursor = 0;
	overrun = false;
	const auto recovered = tap.try_tap_next(cursor, overrun);
	require(recovered.has_value() && overrun,
			"tap should detect overwritten history and resynchronize to a frame");
	require(tap.read_only(), "flight-recorder view must be read-only");
	require(tap.tail_offset() == tail_before_tap,
			"flight recorder must not advance the consumer's shared tail");
}

int process_consumer(const char* name, std::uint64_t count) {
	auto ring = lfrb::ipc::SharedRing::open(name);
	if (!ring.register_consumer()) {
		return 2;
	}
	for (std::uint64_t expected = 0; expected < count; ++expected) {
		auto frame = ring.try_peek();
		while (!frame) {
			ring.wait_for_data(lfrb::HybridWait(200, 8));
			frame = ring.try_peek();
		}
		if (frame->type_id != 7 || frame->payload.size() < 12) {
			return 3;
		}
		std::uint64_t actual_sequence = 0;
		std::uint32_t actual_length = 0;
		std::memcpy(&actual_sequence, frame->payload.data(), sizeof(actual_sequence));
		std::memcpy(&actual_length, frame->payload.data() + sizeof(actual_sequence),
					sizeof(actual_length));
		if (actual_sequence != expected || actual_length != frame->payload.size()) {
			return 4;
		}
		for (std::size_t index = 12; index < frame->payload.size(); ++index) {
			if (frame->payload[index] != static_cast<std::byte>(expected & 0xFFU)) {
				return 5;
			}
		}
		ring.consume(*frame);
	}
	return 0;
}

#if defined(_WIN32)
struct ChildProcess {
	PROCESS_INFORMATION process{};
	ChildProcess() = default;
	ChildProcess(const ChildProcess&) = delete;
	ChildProcess& operator=(const ChildProcess&) = delete;
	ChildProcess(ChildProcess&& other) noexcept : process(other.process) {
		other.process = {};
	}
	~ChildProcess() {
		if (process.hThread != nullptr) {
			::CloseHandle(process.hThread);
		}
		if (process.hProcess != nullptr) {
			::CloseHandle(process.hProcess);
		}
	}
};

ChildProcess launch_child(const std::wstring& name, const wchar_t* executable,
						  std::uint64_t count, const wchar_t* mode = L"--ipc-child") {
	std::wstring command = L"\"";
	command += executable;
	command += L"\" ";
	command += mode;
	command += L" \"" + name + L"\" " + std::to_wstring(count);
	std::vector<wchar_t> mutable_command(command.begin(), command.end());
	mutable_command.push_back(L'\0');
	STARTUPINFOW startup{};
	startup.cb = sizeof(startup);
	ChildProcess child;
	if (::CreateProcessW(executable, mutable_command.data(), nullptr, nullptr, FALSE,
						 CREATE_NO_WINDOW, nullptr, nullptr, &startup,
						 &child.process) == 0) {
		throw std::runtime_error("Failed to start the shared-memory consumer process.");
	}
	return child;
}
#else
pid_t launch_child(const char* executable, const char* name, const char* count,
				   const char* mode = "--ipc-child") {
	const auto child = ::fork();
	if (child < 0) {
		throw std::runtime_error("fork failed while starting the consumer process.");
	}
	if (child == 0) {
		::execlp(executable, executable, mode, name, count,
				 static_cast<char*>(nullptr));
		::_exit(127);
	}
	return child;
}
#endif

#if defined(_WIN32)
ChildProcess launch_named_child(const char*, const std::string& name,
								const char* mode, std::uint64_t count = 0) {
	std::array<wchar_t, 32768> executable_path{};
	const auto path_length = ::GetModuleFileNameW(nullptr, executable_path.data(),
											  static_cast<DWORD>(executable_path.size()));
	if (path_length == 0 || path_length >= executable_path.size()) {
		throw std::runtime_error("Test executable path should be available.");
	}
	const std::wstring wide_name(name.begin(), name.end());
	const std::wstring wide_mode(mode, mode + std::strlen(mode));
	return launch_child(wide_name, executable_path.data(), count, wide_mode.c_str());
}
int wait_for_child(ChildProcess& child) {
	if (::WaitForSingleObject(child.process.hProcess, 30'000) != WAIT_OBJECT_0) {
		::TerminateProcess(child.process.hProcess, 1);
		::WaitForSingleObject(child.process.hProcess, INFINITE);
		throw std::runtime_error("Child process timed out.");
	}
	DWORD exit_code = 1;
	if (::GetExitCodeProcess(child.process.hProcess, &exit_code) == 0) {
		throw std::runtime_error("Could not read child process exit code.");
	}
	return static_cast<int>(exit_code);
}
#else
using ChildProcess = pid_t;
ChildProcess launch_named_child(const char* executable, const std::string& name,
								const char* mode, std::uint64_t count = 0) {
	return launch_child(executable, name.c_str(), std::to_string(count).c_str(), mode);
}
int wait_for_child(ChildProcess child) {
	int status = 0;
	if (::waitpid(child, &status, 0) != child || !WIFEXITED(status)) {
		return 1;
	}
	return WEXITSTATUS(status);
}
#endif

void test_separate_process_transport(const char* executable) {
	constexpr std::uint64_t count = 20'000;
	const auto base_name = test_name() + "_process";
#if defined(_WIN32)
	const auto name = base_name;
#else
	const auto name = "/" + base_name;
#endif
	auto ring = lfrb::ipc::SharedRing::create(name, 1U << 16U);
	auto child = launch_named_child(executable, name, "--ipc-child", count);
	RegionCleanup cleanup{name};
	require(ring.register_producer(), "parent producer should claim shared ring");

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (ring.consumer_health().pid == 0 &&
		   std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	require(ring.consumer_health().pid != 0,
			"independent consumer process should attach and register");

	for (std::uint64_t sequence = 0; sequence < count; ++sequence) {
		const auto payload_size = static_cast<std::uint32_t>(12 + (sequence * 37) % 512);
		auto reservation = ring.try_reserve(payload_size, 7);
		while (!reservation) {
			ring.wait_for_space(payload_size, lfrb::HybridWait(200, 8));
			reservation = ring.try_reserve(payload_size, 7);
		}
		auto payload = reservation->payload();
		const auto payload_size_32 = payload_size;
		std::memcpy(payload.data(), &sequence, sizeof(sequence));
		std::memcpy(payload.data() + sizeof(sequence), &payload_size_32,
					sizeof(payload_size_32));
		std::fill(payload.begin() + 12, payload.end(),
				  static_cast<std::byte>(sequence & 0xFFU));
		ring.commit(std::move(*reservation), payload_size);
	}

	require(wait_for_child(child) == 0,
			"separate-process consumer should validate every frame");
}

void test_process_crash_recovery(const char* executable) {
	constexpr std::uint64_t stale_after_ns = 1'000'000;

	const auto consumer_name_base = test_name() + "_crash_consumer";
#if defined(_WIN32)
	const auto consumer_name = consumer_name_base;
#else
	const auto consumer_name = "/" + consumer_name_base;
#endif
	{
		auto ring = lfrb::ipc::SharedRing::create(consumer_name, 4096);
		RegionCleanup cleanup{consumer_name};
		require(ring.register_producer(), "producer should own the crash-test ring");
		auto reservation = ring.try_reserve(8, 1);
		require(reservation.has_value(), "frame should reserve before consumer crash");
		const std::uint64_t replay_value = 0xAABBCCDD11223344ULL;
		std::memcpy(reservation->payload().data(), &replay_value, sizeof(replay_value));
		ring.commit(std::move(*reservation), sizeof(replay_value));
		auto child = launch_named_child(executable, consumer_name,
									"--ipc-crash-consumer");
		require(wait_for_child(child) == 0, "consumer crash child should exit cleanly");
		std::this_thread::sleep_for(std::chrono::milliseconds(5));
		require(ring.register_consumer(stale_after_ns),
				"dead consumer should be recoverable after its heartbeat expires");
		const auto replay = ring.try_peek();
		require(replay.has_value(), "unretired committed frame should be replayed");
		std::uint64_t recovered_value = 0;
		std::memcpy(&recovered_value, replay->payload.data(), sizeof(recovered_value));
		require(recovered_value == replay_value,
				"recovery should preserve the last committed message");
		ring.consume(*replay);
	}

	const auto producer_name_base = test_name() + "_crash_producer";
#if defined(_WIN32)
	const auto producer_name = producer_name_base;
#else
	const auto producer_name = "/" + producer_name_base;
#endif
	{
		auto ring = lfrb::ipc::SharedRing::create(producer_name, 4096);
		RegionCleanup cleanup{producer_name};
		require(ring.register_consumer(), "consumer should own the crash-test ring");
		auto child = launch_named_child(executable, producer_name,
									"--ipc-crash-producer");
		require(wait_for_child(child) == 0, "producer crash child should exit cleanly");
		std::this_thread::sleep_for(std::chrono::milliseconds(5));
		require(ring.register_producer(stale_after_ns),
				"dead producer should be recoverable after its heartbeat expires");
		auto reservation = ring.try_reserve(16, 2);
		require(reservation.has_value(), "replacement producer should reuse abandoned space");
		const std::uint64_t replacement_value = 0x1234567890ABCDEFULL;
		std::memcpy(reservation->payload().data(), &replacement_value,
					sizeof(replacement_value));
		ring.commit(std::move(*reservation), sizeof(replacement_value));
		const auto recovered = ring.try_peek();
		require(recovered.has_value(), "uncommitted producer frame must stay invisible");
		std::uint64_t actual = 0;
		std::memcpy(&actual, recovered->payload.data(), sizeof(actual));
		require(actual == replacement_value,
				"replacement producer should publish a clean frame after recovery");
		ring.consume(*recovered);
	}
}

} // namespace

int main(int argc, char** argv) {
	if (argc == 4 && std::string_view(argv[1]) == "--ipc-child") {
		try {
			return process_consumer(argv[2], std::stoull(argv[3]));
		} catch (const std::exception& error) {
			std::cerr << "IPC child failure: " << error.what() << '\n';
			return 10;
		}
	}
	if (argc == 4 && (std::string_view(argv[1]) == "--ipc-crash-consumer" ||
					 std::string_view(argv[1]) == "--ipc-crash-producer")) {
		try {
			auto ring = lfrb::ipc::SharedRing::open(argv[2]);
			const bool producer = std::string_view(argv[1]) == "--ipc-crash-producer";
			const bool registered = producer ? ring.register_producer()
										 : ring.register_consumer();
			if (!registered) {
				return 11;
			}
			if (producer) {
				auto pending = ring.try_reserve(64, 99);
				if (!pending) {
					return 12;
				}
				std::fill(pending->payload().begin(), pending->payload().end(),
						  std::byte{0x5A});
			}
#if defined(_WIN32)
			::ExitProcess(0);
#else
			::_exit(0);
#endif
		} catch (const std::exception& error) {
			std::cerr << "IPC crash child failure: " << error.what() << '\n';
			return 13;
		}
	}
	try {
		test_crc32c_and_wire_layout();
		test_local_framing_cancel_and_read_only_tap();
		test_separate_process_transport(argv[0]);
		test_process_crash_recovery(argv[0]);
		std::cout << "All shared-memory IPC tests passed.\n";
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "Shared-memory test failure: " << error.what() << '\n';
		return 1;
	}
}
