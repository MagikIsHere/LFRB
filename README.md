# LFRB Enterprise

[![CI](https://github.com/MagikIsHere/LFRB/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MagikIsHere/LFRB/actions/workflows/ci.yml)

A C++20 shared-memory messaging library for latency-sensitive applications. It pairs the in-process SPSC queue with a relocatable cross-process transport, variable-length zero-copy frames, adaptive peer parking, and read-only diagnostics.

## Product capabilities

- POSIX shared memory (`shm_open`/`mmap`) and Windows named file mappings; the shared control block is exactly 256 bytes and contains offsets, not virtual addresses.
- Single-producer/single-consumer variable-length frames with 8-byte alignment, reserve/write/commit, wrap markers, and safe cancellation.
- Lock-free 32/64-bit shared atomics, acquire/release publication, cache-line-separated roles, and one-time control-block CRC32C validation.
- Adaptive wait: bounded CPU-relax spin, scheduler-yield transition, then process-shared POSIX semaphores or Windows auto-reset events. The final arm/recheck uses a full fence to prevent lost wake-ups.
- Process IDs and monotonic heartbeats support dead-peer detection and explicit re-attachment. Committed but unretired frames are replayed; unpublished reservations are discarded naturally.
- `lfrb-tap` maps the region read-only and inspects retained frames without changing queue state. `lfrb-stat` reports occupancy, high-water mark, drops, and peer health.
- The original fixed-slot SPSC queue remains available for in-process, typed, object-lifetime-safe use.

## Requirements

- C++20 compiler and lock-free 32-bit/64-bit atomic operations on the target.
- CMake 3.20 or newer.
- Windows or POSIX shared memory and named synchronization primitives.

The shared-memory protocol is an ABI between processes. Use the same LFRB ABI version, architecture/endianness, and compatible compiler/runtime across peers. Do not put pointers, C++ object representations, or unversioned application structs on the wire; serialize explicit fixed-width fields. Shared atomics are required to be lock-free, but the C++ standard does not itself specify inter-process atomic semantics; validate the target OS/compiler combination before production deployment.

## Build and verify

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

The GitHub Actions workflow builds and tests Linux with GCC and Clang, macOS with Clang, and Ubuntu sanitizer configurations (ASan/UBSan and TSan). It also runs sample benchmarks and a separate-process IPC producer/consumer plus tap/stat/unlink smoke test. The latest run on `main` passed across this matrix. This verifies those CI configurations; it does not replace validation on your deployment hardware, operating-system versions, or compiler/runtime combination.

Run the in-process example, cross-process example, and benchmarks:

```sh
./build/lfrb_basic
./build/lfrb_ipc_producer /lfrb-demo
./build/lfrb_ipc_consumer /lfrb-demo
./build/lfrb_tap /lfrb-demo --follow
./build/lfrb_stat /lfrb-demo --watch
./build/lfrb_benchmark 2000000
./build/lfrb_latency 100000
```

On Windows, start the producer with a name such as `lfrb-demo` in one terminal, then the consumer in another. POSIX names must begin with `/`. The producer waits for its peer and the sample exchanges 100,000 frames. POSIX regions persist by name until explicitly removed with `lfrb-stat --unlink /lfrb-demo`; Windows mappings disappear when the final process closes its handle.

On multi-configuration generators such as Visual Studio, executables are under `build/Release/`.

## Cross-process zero-copy quick start

The producer creates the region once; the consumer attaches by name. `payload()` is a direct writable view into mapped ring memory. Only the commit publishes the frame to the reader.

```cpp
#include <lfrb/ipc/shared_ring.hpp>
#include <cstring>
#include <utility>

#if defined(_WIN32)
constexpr char region_name[] = "orders";
#else
constexpr char region_name[] = "/orders";
#endif

// Producer process
auto ring = lfrb::ipc::SharedRing::create(region_name, 1U << 20U);
if (!ring.register_producer()) return 1;
const char message[] = "order accepted";
auto slot = ring.try_reserve(sizeof(message), 7);
while (!slot) {
    ring.wait_for_space(sizeof(message));
    slot = ring.try_reserve(sizeof(message), 7);
}
std::memcpy(slot->payload().data(), message, sizeof(message));
ring.commit(std::move(*slot), sizeof(message));

// Consumer process
auto input = lfrb::ipc::SharedRing::open(region_name);
if (!input.register_consumer()) return 1;
auto frame = input.try_peek();
while (!frame) {
    input.wait_for_data();
    frame = input.try_peek();
}
// Process frame->type_id and frame->payload here.
input.consume(*frame); // releases the storage for reuse
```

Always retry `try_reserve`/`try_peek` after a full/empty result. If you abandon a reservation, call `cancel`; never retain its span after commit/cancel. A frame remains valid until `consume`. Only one process may own each registered role.

## In-process SPSC quick start

```cpp
#include <lfrb/spsc_ring_buffer.hpp>
#include <cstdint>

lfrb::SpscRingBuffer<std::uint64_t, 1024> queue;
if (!queue.try_push(42)) return 1;
if (auto value = queue.try_pop()) { /* use *value */ }
```

`Capacity` must be a power of two and at least two. The fixed slot array is allocated once. `try_emplace` supports non-trivial and move-only values; batch methods are available for trivially copyable types.

## Concurrency, recovery, and security contract

Both queues are strictly **SPSC**. Never concurrently register multiple producers or consumers. Stop both roles before unmapping/destroying a region. The shared queue publishes complete records with release/acquire ordering; a consumer releases storage only after it calls `consume`. The adaptive wait uses bounded pause/yield stages before an armed OS wait, and notification is issued only when the peer advertises that it is parking. The full-fence arm/recheck handshake closes the lost-wakeup window.

A dropped peer can be reclaimed with `register_producer(recovery_after_ns)` or `register_consumer(recovery_after_ns)` only after its heartbeat is stale and the OS confirms the recorded PID is gone. Recovery preserves published head/tail positions: a new consumer replays any committed frame not yet retired; a new producer resumes at the last committed head, so a partially written reservation is invisible. This is not durable storage: process/system crashes do not promise persistence, and PID reuse, permissions, or platform process-inspection limits must be considered in deployment.

`lfrb-tap` opens a read-only mapping and maintains a private cursor; it never claims the consumer role or advances shared tail. It is intentionally best-effort: a slow tap can overrun, and records overwritten while a tap reads may not be a consistent snapshot. Do not treat tap output as an audit log or integrity proof. The header CRC32C is a portable check (SSE4.2 accelerated where available); it validates immutable metadata only, not payloads. Application payload checksums are the application's responsibility.

Shared memory is not an authentication boundary. Restrict object permissions/namespaces to trusted local principals and validate all received message types, lengths, and payloads. The on-wire ABI contains no pointers. Use identical compatible builds and explicit serialization between peers. C++ does not standardize cross-process atomics; supported behavior depends on the target operating system, compiler, and lock-free hardware implementation.

The in-process typed queue remains SPSC, requires lock-free 64-bit atomics, and destroys unread values at teardown. Its `size()`, `empty()`, and `full()` results are snapshots, not synchronization primitives.

## Project layout

- `include/lfrb/spsc_ring_buffer.hpp` — typed in-process SPSC queue.
- `include/lfrb/ipc/` — wire layout, shared mappings, framing, and peer APIs.
- `src/ipc/` — platform mappings, process health, monotonic clocks, and CRC32C.
- `tools/lfrb_tap.cpp`, `tools/lfrb_stat.cpp` — passive diagnostic tap and telemetry CLI.
- `examples/ipc_producer.cpp`, `examples/ipc_consumer.cpp` — separate-process demo.
- `tests/test_shared_ring.cpp` — ABI/CRC, framing, tap resynchronization, a real second-process exchange, and abrupt producer/consumer-exit recovery.
- `benchmarks/` — in-process throughput and round-trip latency comparisons.

Benchmarks are local smoke/measurement tools, not performance guarantees. They do not yet pin cores, compare against Unix-domain sockets, or establish production latency claims. Collect repeated, controlled measurements on target hardware before making performance claims.

### Preliminary user-machine snapshot (not a product claim)

A single unpinned Release run was reported on an Intel Core i7-1165G7 (4 cores / 8 logical processors, 16 GB RAM) with Windows 11 Home, build 26300. The exact active clock, power mode, affinity, and compiler used for this particular run were not recorded. These measurements exercise the in-process SPSC queue, not the shared-memory IPC transport.

| Measurement | SPSC ring | Mutex baseline |
| --- | ---: | ---: |
| Throughput (messages/s) | 405,778,282 | 22,153,251 |
| Round-trip latency p50 (ns) | 200 | 200 |
| Round-trip latency p99 (ns) | 300 | 7,600 |
| Round-trip latency p99.9 (ns) | 2,800 | 13,000 |

This is one local run, without core pinning or repeated statistical sampling. The SPSC path busy-spins while the mutex/condition-variable baseline may block, so the results compare those specific implementations and wait behaviors; they are not a controlled apples-to-apples IPC benchmark. Do not use these numbers as customer-facing performance claims. For a meaningful comparison, add repeated pinned-core runs and an IPC baseline such as a Unix-domain socket, and record exact compiler/build flags and machine conditions.

## Evaluation and commercial availability

The source, examples, and CI results are available for technical evaluation. For evaluation questions or commercial-interest inquiries, start in the [Welcome / Evaluation / Commercial Inquiries discussion](https://github.com/MagikIsHere/LFRB/discussions/1). This is an inquiry channel, not a support or service-level commitment.

The commercial license is still a draft, provides no completed commercial grant, and has not been represented as counsel-approved. Do not treat this repository as permission to use or deploy the Enterprise components. No paid package, support commitment, or production performance guarantee is currently offered.

CMake install/export rules are intentionally disabled while `LICENSE.txt` remains a draft or contains licensor placeholders. Commercial distribution and package installation require a completed license and review by the licensor's counsel. The project can be built and tested from source in the meantime.

After the license is finalized, the intended consumer interface is:

```cmake
find_package(lfrb 1 CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE lfrb::lfrb)
```

The public headers are `<lfrb/ipc/shared_ring.hpp>` and `<lfrb/spsc_ring_buffer.hpp>`.

## Provenance

This project was created as a fresh C++20 implementation for LFRB in a workspace with no pre-existing product source or Git history. The implementation was developed with AI assistance from the supplied product specifications; no third-party implementation source was intentionally imported. This note describes the project workspace's origin, not a legal authorship, ownership, or license-clearance opinion. Review dependencies and obtain appropriate legal advice before commercial distribution.

## Licensing

The standalone in-process SPSC component is MIT-licensed in [COMMUNITY-LICENSE.txt](COMMUNITY-LICENSE.txt). The Enterprise IPC, framing, recovery, and tools are proprietary under [LICENSE.txt](LICENSE.txt). The commercial license intentionally contains licensor/contact placeholders; complete them and obtain legal review before distributing or selling the Enterprise components.
