#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace lfrb::ipc {

class ShmRegion final {
public:
	ShmRegion() noexcept = default;
	ShmRegion(const ShmRegion&) = delete;
	ShmRegion& operator=(const ShmRegion&) = delete;
	ShmRegion(ShmRegion&& other) noexcept;
	ShmRegion& operator=(ShmRegion&& other) noexcept;
	~ShmRegion() noexcept;

	[[nodiscard]] static ShmRegion create(std::string_view name,
										  std::uint64_t capacity_bytes);
	[[nodiscard]] static ShmRegion open(std::string_view name,
										bool read_only = false);
	static void unlink(std::string_view name);

	[[nodiscard]] std::byte* data() noexcept { return data_; }
	[[nodiscard]] const std::byte* data() const noexcept { return data_; }
	[[nodiscard]] std::size_t size_bytes() const noexcept { return size_bytes_; }
	[[nodiscard]] bool read_only() const noexcept { return read_only_; }
	[[nodiscard]] explicit operator bool() const noexcept { return data_ != nullptr; }
	void wait_for_event(bool data_event) const;
	void notify_event(bool data_event) const;

private:
	void close() noexcept;

	std::byte* data_ = nullptr;
	std::size_t size_bytes_ = 0;
	void* native_handle_ = nullptr;
	void* data_event_ = nullptr;
	void* space_event_ = nullptr;
	bool read_only_ = false;
};

} // namespace lfrb::ipc
