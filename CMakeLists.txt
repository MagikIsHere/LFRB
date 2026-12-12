cmake_minimum_required(VERSION 3.20)
project(lfrb VERSION 1.0.0 LANGUAGES CXX)

include(CTest)
include(CMakePackageConfigHelpers)
find_package(Threads REQUIRED)

option(LFRB_BUILD_EXAMPLES "Build the usage examples" ON)
option(LFRB_BUILD_BENCHMARKS "Build the standalone benchmarks" ON)
option(LFRB_BUILD_TOOLS "Build the diagnostic command-line tools" ON)

add_library(lfrb STATIC
	src/ipc/shared_layout.cpp
	src/ipc/shm_region.cpp
	src/ipc/shared_ring.cpp
)
add_library(lfrb::lfrb ALIAS lfrb)
target_compile_features(lfrb PUBLIC cxx_std_20)
target_include_directories(lfrb PUBLIC
	$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
	$<INSTALL_INTERFACE:include>
)
target_link_libraries(lfrb PUBLIC Threads::Threads)
if(UNIX AND NOT APPLE)
	find_library(LFRB_RT_LIBRARY rt)
	if(LFRB_RT_LIBRARY)
		target_link_libraries(lfrb PUBLIC ${LFRB_RT_LIBRARY})
	endif()
endif()

function(lfrb_configure_target target)
	if(MSVC)
		target_compile_options(${target} PRIVATE /W4 /permissive- /wd4324)
	else()
		target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
	endif()
endfunction()

lfrb_configure_target(lfrb)

if(BUILD_TESTING)
	add_executable(lfrb_tests tests/test_spsc_ring_buffer.cpp)
	target_link_libraries(lfrb_tests PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_tests)
	add_test(NAME lfrb_tests COMMAND lfrb_tests)

	add_executable(lfrb_ipc_tests tests/test_shared_ring.cpp)
	target_link_libraries(lfrb_ipc_tests PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_ipc_tests)
	add_test(NAME lfrb_ipc_tests COMMAND lfrb_ipc_tests)
endif()

if(LFRB_BUILD_EXAMPLES)
	add_executable(lfrb_basic examples/basic.cpp)
	target_link_libraries(lfrb_basic PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_basic)

	add_executable(lfrb_ipc_producer examples/ipc_producer.cpp)
	target_link_libraries(lfrb_ipc_producer PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_ipc_producer)

	add_executable(lfrb_ipc_consumer examples/ipc_consumer.cpp)
	target_link_libraries(lfrb_ipc_consumer PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_ipc_consumer)
endif()

if(LFRB_BUILD_BENCHMARKS)
	add_executable(lfrb_benchmark benchmarks/throughput.cpp)
	target_link_libraries(lfrb_benchmark PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_benchmark)

	add_executable(lfrb_latency benchmarks/latency.cpp)
	target_link_libraries(lfrb_latency PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_latency)
endif()

if(LFRB_BUILD_TOOLS)
	add_executable(lfrb_tap tools/lfrb_tap.cpp)
	target_link_libraries(lfrb_tap PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_tap)

	add_executable(lfrb_stat tools/lfrb_stat.cpp)
	target_link_libraries(lfrb_stat PRIVATE lfrb::lfrb Threads::Threads)
	lfrb_configure_target(lfrb_stat)
endif()

file(READ "${CMAKE_CURRENT_SOURCE_DIR}/LICENSE.txt" LFRB_COMMERCIAL_LICENSE_TEXT)
if(LFRB_COMMERCIAL_LICENSE_TEXT MATCHES "DRAFT" OR
   LFRB_COMMERCIAL_LICENSE_TEXT MATCHES "\\[LICENSOR LEGAL NAME\\]" OR
   LFRB_COMMERCIAL_LICENSE_TEXT MATCHES "\\[LICENSOR CONTACT EMAIL\\]")
	message(STATUS "CMake install rules are disabled until LICENSE.txt is finalized and reviewed.")
else()
	include(GNUInstallDirs)
	if(LFRB_BUILD_TOOLS)
		install(TARGETS lfrb_tap lfrb_stat RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
	endif()
	set(lfrb_package_dir ${CMAKE_INSTALL_LIBDIR}/cmake/lfrb)
	configure_package_config_file(
		cmake/lfrbConfig.cmake.in
		${CMAKE_CURRENT_BINARY_DIR}/lfrbConfig.cmake
		INSTALL_DESTINATION ${lfrb_package_dir}
	)
	write_basic_package_version_file(
		${CMAKE_CURRENT_BINARY_DIR}/lfrbConfigVersion.cmake
		VERSION ${PROJECT_VERSION}
		COMPATIBILITY SameMajorVersion
	)

	install(TARGETS lfrb EXPORT lfrbTargets
		ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
		LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
		RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
	)
	install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
	install(FILES LICENSE.txt COMMUNITY-LICENSE.txt
		DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/lfrb
	)
	install(EXPORT lfrbTargets
		FILE lfrbTargets.cmake
		NAMESPACE lfrb::
		DESTINATION ${lfrb_package_dir}
	)
	install(FILES
		${CMAKE_CURRENT_BINARY_DIR}/lfrbConfig.cmake
		${CMAKE_CURRENT_BINARY_DIR}/lfrbConfigVersion.cmake
		DESTINATION ${lfrb_package_dir}
	)
endif()
