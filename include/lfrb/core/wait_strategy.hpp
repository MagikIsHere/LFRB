#pragma once

#include <atomic>
#include <cstddef>
#include <thread>

#include <lfrb/spsc_ring_buffer.hpp>

namespace lfrb {

/// Spins briefly, yields during the hand-off window, then uses C++20 atomic
/// wait/notify, which maps to OS parking primitives on supported runtimes.
class HybridWait final {
public:
	explicit HybridWait(std::size_t spin_count = 2'000,
						std::size_t yield_count = 32) noexcept
		: spin_count_(spin_count), yield_count_(yield_count) {}

	template <class Atomic, class WaitingFlag, class Park>
	void wait(Atomic value, typename Atomic::value_type expected,
			  WaitingFlag waiting, Park&& park) const {
		for (std::size_t spin = 0; spin < spin_count_; ++spin) {
			if (value.load(std::memory_order_acquire) != expected) {
				return;
			}
			detail::cpu_relax();
		}

		for (std::size_t attempt = 0; attempt < yield_count_; ++attempt) {
			if (value.load(std::memory_order_acquire) != expected) {
				return;
			}
			std::this_thread::yield();
		}

		waiting.store(1, std::memory_order_relaxed);
		std::atomic_thread_fence(std::memory_order_seq_cst);
		try {
			if (value.load(std::memory_order_acquire) == expected) {
				park();
			}
		} catch (...) {
			waiting.store(0, std::memory_order_release);
			throw;
		}
		waiting.store(0, std::memory_order_release);
	}

	template <class WaitingFlag, class Notify>
	static void notify_one(WaitingFlag waiting, Notify&& notify) {
		std::atomic_thread_fence(std::memory_order_seq_cst);
		if (waiting.load(std::memory_order_acquire) != 0) {
			notify();
		}
	}

private:
	std::size_t spin_count_;
	std::size_t yield_count_;
};

} // namespace lfrb
