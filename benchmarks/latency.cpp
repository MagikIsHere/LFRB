#include <lfrb/spsc_ring_buffer.hpp>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
constexpr std::uint64_t warmup_count = 1'000;

std::uint64_t percentile(const std::vector<std::uint64_t>& sorted,
						 double fraction) {
	const auto rank = static_cast<std::size_t>(
		std::ceil(fraction * static_cast<double>(sorted.size())));
	return sorted[std::max<std::size_t>(rank, 1) - 1];
}

void report(const char* label, std::vector<std::uint64_t>& samples) {
	std::sort(samples.begin(), samples.end());
	std::cout << label << " round-trip latency (ns): p50="
			  << percentile(samples, 0.50) << " p99="
			  << percentile(samples, 0.99) << " p99.9="
			  << percentile(samples, 0.999) << '\n';
}

void benchmark_ring(std::uint64_t sample_count) {
	lfrb::SpscRingBuffer<std::uint64_t, 2> requests;
	lfrb::SpscRingBuffer<std::uint64_t, 2> responses;
	const auto total = warmup_count + sample_count;
	std::vector<std::uint64_t> samples;
	samples.reserve(static_cast<std::size_t>(sample_count));
	bool values_match = true;

	std::thread responder([&] {
		for (std::uint64_t index = 0; index < total; ++index) {
			auto request = requests.try_pop();
			while (!request) {
				request = requests.try_pop();
			}
			while (!responses.try_push(*request)) {
			}
		}
	});

	for (std::uint64_t index = 0; index < total; ++index) {
		const auto start = Clock::now();
		while (!requests.try_push(index)) {
		}
		auto response = responses.try_pop();
		while (!response) {
			response = responses.try_pop();
		}
		const auto finish = Clock::now();
		values_match = values_match && *response == index;
		if (index >= warmup_count) {
			samples.push_back(static_cast<std::uint64_t>(
				std::chrono::duration_cast<std::chrono::nanoseconds>(finish - start)
					.count()));
		}
	}

	responder.join();
	if (!values_match) {
		std::cerr << "SPSC latency benchmark received an invalid response.\n";
		return;
	}
	report("SPSC ring buffer", samples);
}

void benchmark_mutex(std::uint64_t sample_count) {
	std::mutex mutex;
	std::condition_variable changed;
	std::uint64_t request = 0;
	std::uint64_t response = 0;
	bool request_ready = false;
	const auto total = warmup_count + sample_count;
	std::vector<std::uint64_t> samples;
	samples.reserve(static_cast<std::size_t>(sample_count));
	bool values_match = true;

	std::thread responder([&] {
		std::unique_lock lock(mutex);
		for (std::uint64_t index = 0; index < total; ++index) {
			changed.wait(lock, [&] { return request_ready; });
			response = request;
			request_ready = false;
			lock.unlock();
			changed.notify_one();
			lock.lock();
		}
	});

	for (std::uint64_t index = 0; index < total; ++index) {
		const auto start = Clock::now();
		std::unique_lock lock(mutex);
		request = index;
		request_ready = true;
		lock.unlock();
		changed.notify_one();
		lock.lock();
		changed.wait(lock, [&] { return !request_ready; });
		const auto finish = Clock::now();
		values_match = values_match && response == index;
		if (index >= warmup_count) {
			samples.push_back(static_cast<std::uint64_t>(
				std::chrono::duration_cast<std::chrono::nanoseconds>(finish - start)
					.count()));
		}
	}

	responder.join();
	if (!values_match) {
		std::cerr << "Mutex latency benchmark received an invalid response.\n";
		return;
	}
	report("Mutex + condition_variable", samples);
}

} // namespace

int main(int argc, char** argv) {
	std::uint64_t sample_count = 100'000;
	if (argc > 1) {
		char* end = nullptr;
		const auto parsed = std::strtoull(argv[1], &end, 10);
		if (end == argv[1] || *end != '\0' || parsed == 0) {
			std::cerr << "Usage: lfrb_latency [positive-sample-count]\n";
			return 2;
		}
		sample_count = parsed;
	}

	std::cout << "Ping-pong round-trip latency; " << sample_count
			  << " measured samples per implementation (informational).\n";
	benchmark_ring(sample_count);
	benchmark_mutex(sample_count);
	return 0;
}
