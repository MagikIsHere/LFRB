#include <lfrb/ipc/shm_region.hpp>

#include <lfrb/ipc/shared_layout.hpp>

#include <atomic>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <Windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <semaphore.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace lfrb::ipc {
namespace {

[[noreturn]] void throw_system_error(const char* operation, int error) {
#if defined(_WIN32)
	throw std::system_error(error, std::system_category(), operation);
#else
	throw std::system_error(error, std::generic_category(), operation);
#endif
}

std::uint64_t stable_hash(std::string_view value) noexcept {
	std::uint64_t hash = 14695981039346656037ULL;
	for (const auto character : value) {
		hash ^= static_cast<unsigned char>(character);
		hash *= 1099511628211ULL;
	}
	return hash;
}

std::string event_name(std::string_view mapping_name, const char* channel) {
	constexpr char digits[] = "0123456789abcdef";
	const auto hash = stable_hash(mapping_name);
	std::string result;
#if defined(_WIN32)
	result = "Local\\LFRB_";
#else
	result = "/lfrb_";
#endif
	for (int shift = 60; shift >= 0; shift -= 4) {
		result.push_back(digits[(hash >> shift) & 0xFU]);
	}
	result.push_back('_');
	result.append(channel);
	return result;
}

std::string native_name(std::string_view name) {
	if (name.empty()) {
		throw std::invalid_argument("Shared-memory name must not be empty.");
	}
#if defined(_WIN32)
	constexpr std::string_view prefix = "Local\\";
	if (name.find_first_of("\\/") != std::string_view::npos) {
		throw std::invalid_argument("Windows shared-memory names must not contain path separators.");
	}
	std::string result(prefix);
	result.append(name);
	return result;
#else
	if (name.front() != '/' || name.find('/', 1) != std::string_view::npos) {
		throw std::invalid_argument("POSIX shared-memory names must start with '/' and contain no other '/'.");
	}
	return std::string(name);
#endif
}

void validate_capacity(std::uint64_t capacity) {
	if (!is_power_of_two(capacity) || capacity < 4096 ||
		capacity > static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max() -
											  shared_header_size)) {
		throw std::invalid_argument(
			"Shared ring capacity must be a power of two of at least 4096 bytes and fit in size_t.");
	}
}

void initialize_header(SharedControlBlock& header, std::uint64_t capacity) {
	std::memset(&header, 0, sizeof(header));
	header.magic = shared_magic;
	header.abi_version = shared_abi_version;
	header.header_size = shared_header_size;
	header.ring_capacity_bytes = capacity;
	header.ring_mask = capacity - 1;
	header.data_offset = shared_header_size;
	header.crc32_header = crc32c(&header, offsetof(SharedControlBlock, state_flags));
	std::atomic_ref<std::uint32_t>(header.state_flags)
		.store(shared_state_ready, std::memory_order_release);
}

std::uint64_t validate_header(const SharedControlBlock& header,
							  std::size_t mapped_size) {
	if (header.magic != shared_magic || header.abi_version != shared_abi_version ||
		header.header_size != shared_header_size ||
		header.data_offset != shared_header_size ||
		std::atomic_ref<std::uint32_t>(
				const_cast<std::uint32_t&>(header.state_flags))
				.load(std::memory_order_acquire) != shared_state_ready ||
		header.crc32_header !=
			crc32c(&header, offsetof(SharedControlBlock, state_flags))) {
		throw std::runtime_error("Shared-memory header is invalid or has an unsupported ABI.");
	}

	validate_capacity(header.ring_capacity_bytes);
	if (header.ring_mask != header.ring_capacity_bytes - 1 ||
		header.ring_capacity_bytes > mapped_size - shared_header_size) {
		throw std::runtime_error("Shared-memory region size does not match its header.");
	}
	return header.ring_capacity_bytes;
}

} // namespace

ShmRegion ShmRegion::create(std::string_view name, std::uint64_t capacity_bytes) {
	validate_capacity(capacity_bytes);
	const auto os_name = native_name(name);
	const auto total_size = static_cast<std::size_t>(shared_header_size + capacity_bytes);
	ShmRegion region;

#if defined(_WIN32)
	HANDLE handle = ::CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
		static_cast<DWORD>(static_cast<std::uint64_t>(total_size) >> 32),
		static_cast<DWORD>(total_size & 0xFFFFFFFFULL), os_name.c_str());
	if (handle == nullptr) {
		throw_system_error("CreateFileMapping", static_cast<int>(::GetLastError()));
	}
	if (::GetLastError() == ERROR_ALREADY_EXISTS) {
		::CloseHandle(handle);
		throw std::runtime_error("Shared-memory region already exists.");
	}
	auto* view = static_cast<std::byte*>(
		::MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, total_size));
	if (view == nullptr) {
		const auto error = static_cast<int>(::GetLastError());
		::CloseHandle(handle);
		throw_system_error("MapViewOfFile", error);
	}
	region.native_handle_ = handle;
#else
	const int fd = ::shm_open(os_name.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600);
	if (fd < 0) {
		throw_system_error("shm_open(create)", errno);
	}
	if (::ftruncate(fd, static_cast<off_t>(total_size)) != 0) {
		const auto error = errno;
		::close(fd);
		::shm_unlink(os_name.c_str());
		throw_system_error("ftruncate", error);
	}
	void* mapping = ::mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
	if (mapping == MAP_FAILED) {
		const auto error = errno;
		::close(fd);
		::shm_unlink(os_name.c_str());
		throw_system_error("mmap(create)", error);
	}
	region.native_handle_ = reinterpret_cast<void*>(static_cast<std::intptr_t>(fd) + 1);
	auto* view = static_cast<std::byte*>(mapping);
#endif

	region.data_ = view;
	region.size_bytes_ = total_size;
	region.read_only_ = false;
	initialize_header(*reinterpret_cast<SharedControlBlock*>(view), capacity_bytes);
	const auto data_name = event_name(os_name, "data");
	const auto space_name = event_name(os_name, "space");
#if defined(_WIN32)
	region.data_event_ = ::CreateEventA(nullptr, FALSE, FALSE, data_name.c_str());
	if (region.data_event_ == nullptr) {
		throw_system_error("CreateEvent(data)", static_cast<int>(::GetLastError()));
	}
	region.space_event_ = ::CreateEventA(nullptr, FALSE, FALSE, space_name.c_str());
	if (region.space_event_ == nullptr) {
		throw_system_error("CreateEvent(space)", static_cast<int>(::GetLastError()));
	}
#else
	region.data_event_ = ::sem_open(data_name.c_str(), O_CREAT, 0600, 0);
	if (region.data_event_ == SEM_FAILED) {
		region.data_event_ = nullptr;
		throw_system_error("sem_open(data)", errno);
	}
	region.space_event_ = ::sem_open(space_name.c_str(), O_CREAT, 0600, 0);
	if (region.space_event_ == SEM_FAILED) {
		region.space_event_ = nullptr;
		throw_system_error("sem_open(space)", errno);
	}
#endif
	return region;
}

ShmRegion ShmRegion::open(std::string_view name, bool read_only) {
	const auto os_name = native_name(name);
	ShmRegion region;
#if defined(_WIN32)
	HANDLE handle = ::OpenFileMappingA(read_only ? FILE_MAP_READ : FILE_MAP_ALL_ACCESS,
									   FALSE, os_name.c_str());
	if (handle == nullptr) {
		throw_system_error("OpenFileMapping", static_cast<int>(::GetLastError()));
	}
	auto* header_view = static_cast<const SharedControlBlock*>(::MapViewOfFile(
		handle, FILE_MAP_READ, 0, 0, shared_header_size));
	if (header_view == nullptr) {
		const auto error = static_cast<int>(::GetLastError());
		::CloseHandle(handle);
		throw_system_error("MapViewOfFile(header)", error);
	}
	std::uint64_t capacity = 0;
	try {
		capacity = validate_header(*header_view,
			std::numeric_limits<std::size_t>::max());
	} catch (...) {
		::UnmapViewOfFile(header_view);
		::CloseHandle(handle);
		throw;
	}
	::UnmapViewOfFile(header_view);
	const auto total_size = static_cast<std::size_t>(shared_header_size + capacity);
	auto* view = static_cast<std::byte*>(::MapViewOfFile(
		handle, read_only ? FILE_MAP_READ : FILE_MAP_ALL_ACCESS, 0, 0, total_size));
	if (view == nullptr) {
		const auto error = static_cast<int>(::GetLastError());
		::CloseHandle(handle);
		throw_system_error("MapViewOfFile(region)", error);
	}
	region.native_handle_ = handle;
#else
	const int fd = ::shm_open(os_name.c_str(), read_only ? O_RDONLY : O_RDWR, 0);
	if (fd < 0) {
		throw_system_error("shm_open(open)", errno);
	}
	struct stat status {};
	if (::fstat(fd, &status) != 0) {
		const auto error = errno;
		::close(fd);
		throw_system_error("fstat", error);
	}
	if (status.st_size < static_cast<off_t>(shared_header_size) ||
		static_cast<std::uintmax_t>(status.st_size) >
			std::numeric_limits<std::size_t>::max()) {
		::close(fd);
		throw std::runtime_error("Shared-memory object has an invalid size.");
	}
	const auto total_size = static_cast<std::size_t>(status.st_size);
	const int protection = read_only ? PROT_READ : (PROT_READ | PROT_WRITE);
	void* mapping = ::mmap(nullptr, total_size, protection, MAP_SHARED, fd, 0);
	if (mapping == MAP_FAILED) {
		const auto error = errno;
		::close(fd);
		throw_system_error("mmap(open)", error);
	}
	region.native_handle_ = reinterpret_cast<void*>(static_cast<std::intptr_t>(fd) + 1);
	auto* view = static_cast<std::byte*>(mapping);
	region.size_bytes_ = total_size;
	region.read_only_ = read_only;
	region.data_ = view;
	const auto* header = reinterpret_cast<const SharedControlBlock*>(view);
	static_cast<void>(validate_header(*header, total_size));
#endif

#if defined(_WIN32)
	region.data_ = view;
	region.size_bytes_ = total_size;
	region.read_only_ = read_only;
#endif
	const auto data_name = event_name(os_name, "data");
	const auto space_name = event_name(os_name, "space");
#if defined(_WIN32)
	region.data_event_ = ::OpenEventA(
		read_only ? SYNCHRONIZE : (SYNCHRONIZE | EVENT_MODIFY_STATE), FALSE,
		data_name.c_str());
	if (region.data_event_ == nullptr) {
		throw_system_error("OpenEvent(data)", static_cast<int>(::GetLastError()));
	}
	region.space_event_ = ::OpenEventA(
		read_only ? SYNCHRONIZE : (SYNCHRONIZE | EVENT_MODIFY_STATE), FALSE,
		space_name.c_str());
	if (region.space_event_ == nullptr) {
		throw_system_error("OpenEvent(space)", static_cast<int>(::GetLastError()));
	}
#else
	region.data_event_ = ::sem_open(data_name.c_str(), 0);
	if (region.data_event_ == SEM_FAILED) {
		region.data_event_ = nullptr;
		throw_system_error("sem_open(data)", errno);
	}
	region.space_event_ = ::sem_open(space_name.c_str(), 0);
	if (region.space_event_ == SEM_FAILED) {
		region.space_event_ = nullptr;
		throw_system_error("sem_open(space)", errno);
	}
#endif
	return region;
}

void ShmRegion::unlink(std::string_view name) {
	const auto os_name = native_name(name);
#if defined(_WIN32)
	static_cast<void>(os_name);
	throw std::runtime_error(
		"Windows named mappings are released when the final mapping handle closes; unlink is not supported.");
#else
	if (::shm_unlink(os_name.c_str()) != 0 && errno != ENOENT) {
		throw_system_error("shm_unlink", errno);
	}
	const auto data_name = event_name(os_name, "data");
	const auto space_name = event_name(os_name, "space");
	if (::sem_unlink(data_name.c_str()) != 0 && errno != ENOENT) {
		throw_system_error("sem_unlink(data)", errno);
	}
	if (::sem_unlink(space_name.c_str()) != 0 && errno != ENOENT) {
		throw_system_error("sem_unlink(space)", errno);
	}
#endif
}

ShmRegion::ShmRegion(ShmRegion&& other) noexcept
	: data_(std::exchange(other.data_, nullptr)),
	  size_bytes_(std::exchange(other.size_bytes_, 0)),
	  native_handle_(std::exchange(other.native_handle_, nullptr)),
	  data_event_(std::exchange(other.data_event_, nullptr)),
	  space_event_(std::exchange(other.space_event_, nullptr)),
	  read_only_(std::exchange(other.read_only_, false)) {}

ShmRegion& ShmRegion::operator=(ShmRegion&& other) noexcept {
	if (this != &other) {
		close();
		data_ = std::exchange(other.data_, nullptr);
		size_bytes_ = std::exchange(other.size_bytes_, 0);
		native_handle_ = std::exchange(other.native_handle_, nullptr);
		data_event_ = std::exchange(other.data_event_, nullptr);
		space_event_ = std::exchange(other.space_event_, nullptr);
		read_only_ = std::exchange(other.read_only_, false);
	}
	return *this;
}

ShmRegion::~ShmRegion() noexcept { close(); }

void ShmRegion::wait_for_event(bool data_event) const {
	void* const event = data_event ? data_event_ : space_event_;
	if (event == nullptr) {
		throw std::logic_error("Shared-memory wait event is not attached.");
	}
#if defined(_WIN32)
	const auto result = ::WaitForSingleObject(static_cast<HANDLE>(event), INFINITE);
	if (result != WAIT_OBJECT_0) {
		throw_system_error("WaitForSingleObject", static_cast<int>(::GetLastError()));
	}
#else
	auto* semaphore = static_cast<sem_t*>(event);
	while (::sem_wait(semaphore) != 0) {
		if (errno != EINTR) {
			throw_system_error("sem_wait", errno);
		}
	}
#endif
}

void ShmRegion::notify_event(bool data_event) const {
	void* const event = data_event ? data_event_ : space_event_;
	if (event == nullptr || read_only_) {
		throw std::logic_error("Shared-memory event is unavailable for notification.");
	}
#if defined(_WIN32)
	if (::SetEvent(static_cast<HANDLE>(event)) == 0) {
		throw_system_error("SetEvent", static_cast<int>(::GetLastError()));
	}
#else
	if (::sem_post(static_cast<sem_t*>(event)) != 0) {
		throw_system_error("sem_post", errno);
	}
#endif
}

void ShmRegion::close() noexcept {
	if (data_ != nullptr) {
#if defined(_WIN32)
		::UnmapViewOfFile(data_);
#else
		::munmap(data_, size_bytes_);
#endif
		data_ = nullptr;
	}
	if (data_event_ != nullptr) {
#if defined(_WIN32)
		::CloseHandle(static_cast<HANDLE>(data_event_));
#else
		::sem_close(static_cast<sem_t*>(data_event_));
#endif
		data_event_ = nullptr;
	}
	if (space_event_ != nullptr) {
#if defined(_WIN32)
		::CloseHandle(static_cast<HANDLE>(space_event_));
#else
		::sem_close(static_cast<sem_t*>(space_event_));
#endif
		space_event_ = nullptr;
	}
	if (native_handle_ != nullptr) {
#if defined(_WIN32)
		::CloseHandle(static_cast<HANDLE>(native_handle_));
#else
		::close(static_cast<int>(reinterpret_cast<std::intptr_t>(native_handle_) - 1));
#endif
		native_handle_ = nullptr;
	}
	size_bytes_ = 0;
	read_only_ = false;
}

} // namespace lfrb::ipc
