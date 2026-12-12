#include <lfrb/ipc/shared_layout.hpp>

#include <chrono>
#include <cstring>

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <Windows.h>
#if defined(_M_X64)
#include <intrin.h>
#include <nmmintrin.h>
#endif
#else
#include <cerrno>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#if defined(__x86_64__)
#include <cpuid.h>
#include <nmmintrin.h>
#endif
#endif

namespace lfrb::ipc {
namespace {

constexpr std::uint32_t crc32c_reflected_polynomial = 0x82F63B78U;

#if defined(_M_X64) || defined(__x86_64__)
#if defined(_MSC_VER)
bool hardware_crc32c_available() noexcept {
	int registers[4]{};
	__cpuid(registers, 1);
	return (registers[2] & (1 << 20)) != 0;
}
#else
bool hardware_crc32c_available() noexcept {
	unsigned int eax = 0;
	unsigned int ebx = 0;
	unsigned int ecx = 0;
	unsigned int edx = 0;
	return __get_cpuid(1, &eax, &ebx, &ecx, &edx) != 0 &&
		(ecx & bit_SSE4_2) != 0;
}
#endif

#if defined(_MSC_VER)
std::uint32_t hardware_crc32c(const void* data, std::size_t length) noexcept {
#else
__attribute__((target("sse4.2")))
std::uint32_t hardware_crc32c(const void* data, std::size_t length) noexcept {
#endif
	const auto* bytes = static_cast<const unsigned char*>(data);
	std::uint64_t crc = ~std::uint32_t{0};
	while (length >= sizeof(std::uint64_t)) {
		std::uint64_t word = 0;
		std::memcpy(&word, bytes, sizeof(word));
		crc = _mm_crc32_u64(crc, word);
		bytes += sizeof(word);
		length -= sizeof(word);
	}
	auto result = static_cast<std::uint32_t>(crc);
	while (length-- != 0) {
		result = _mm_crc32_u8(result, *bytes++);
	}
	return ~result;
}
#endif

} // namespace

std::uint32_t crc32c(const void* data, std::size_t length) noexcept {
#if defined(_M_X64) || defined(__x86_64__)
	static const bool use_hardware = hardware_crc32c_available();
	if (use_hardware) {
		return hardware_crc32c(data, length);
	}
#endif
	auto crc = ~std::uint32_t{0};
	const auto* bytes = static_cast<const unsigned char*>(data);
	for (std::size_t index = 0; index < length; ++index) {
		crc ^= bytes[index];
		for (unsigned bit = 0; bit < 8; ++bit) {
			const auto mask = 0U - (crc & 1U);
			crc = (crc >> 1U) ^ (crc32c_reflected_polynomial & mask);
		}
	}
	return ~crc;
}

std::uint32_t current_process_id() noexcept {
#if defined(_WIN32)
	return static_cast<std::uint32_t>(::GetCurrentProcessId());
#else
	return static_cast<std::uint32_t>(::getpid());
#endif
}

std::uint64_t monotonic_time_ns() noexcept {
#if defined(_WIN32)
	LARGE_INTEGER counter{};
	LARGE_INTEGER frequency{};
	if (::QueryPerformanceCounter(&counter) == 0 ||
		::QueryPerformanceFrequency(&frequency) == 0 || frequency.QuadPart <= 0) {
		return static_cast<std::uint64_t>(
			std::chrono::steady_clock::now().time_since_epoch().count());
	}
	const auto ticks = static_cast<std::uint64_t>(counter.QuadPart);
	const auto ticks_per_second = static_cast<std::uint64_t>(frequency.QuadPart);
	const auto whole_seconds = ticks / ticks_per_second;
	const auto remaining_ticks = ticks % ticks_per_second;
	return whole_seconds * 1'000'000'000ULL +
		   (remaining_ticks * 1'000'000'000ULL) / ticks_per_second;
#else
	timespec time{};
	if (::clock_gettime(CLOCK_MONOTONIC, &time) != 0) {
		return static_cast<std::uint64_t>(
			std::chrono::steady_clock::now().time_since_epoch().count());
	}
	return static_cast<std::uint64_t>(time.tv_sec) * 1'000'000'000ULL +
		   static_cast<std::uint64_t>(time.tv_nsec);
#endif
}

bool process_is_alive(std::uint32_t pid) noexcept {
	if (pid == 0) {
		return false;
	}
#if defined(_WIN32)
	HANDLE process = ::OpenProcess(SYNCHRONIZE, FALSE, pid);
	if (process == nullptr) {
		return ::GetLastError() == ERROR_ACCESS_DENIED;
	}
	const auto result = ::WaitForSingleObject(process, 0) == WAIT_TIMEOUT;
	::CloseHandle(process);
	return result;
#else
	if (::kill(static_cast<pid_t>(pid), 0) == 0) {
		return true;
	}
	return errno == EPERM;
#endif
}

bool is_power_of_two(std::uint64_t value) noexcept {
	return value != 0 && (value & (value - 1)) == 0;
}

} // namespace lfrb::ipc
