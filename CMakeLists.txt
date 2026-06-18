cmake_minimum_required(VERSION 3.14)
project(mq_middleware LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ==================== 编译选项 ====================
if(MSVC)
    add_compile_options(/W4 /permissive- /Zc:__cplusplus)
    # Release优化
    if(CMAKE_BUILD_TYPE STREQUAL "Release")
        add_compile_options(/O2 /GL /DNDEBUG)
    endif()
else()
    add_compile_options(-Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion)
    # 架构优化
    if(CMAKE_BUILD_TYPE STREQUAL "Release")
        if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
            add_compile_options(-O3 -march=native -mtune=native -DNDEBUG)
        elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|ARM64")
            add_compile_options(-O3 -mcpu=native -DNDEBUG)
        else()
            add_compile_options(-O3 -DNDEBUG)
        endif()
    endif()
endif()

# 可选：内存追踪埋点
option(MQ_MEM_TRACK "Enable global new/delete memory tracker" OFF)
if(MQ_MEM_TRACK)
    add_compile_definitions(MQ_ENABLE_MEMORY_TRACKER)
endif()

# ==================== 库目标 ====================
add_library(mq STATIC
    src/memory_tracker.cpp
    src/memory_pool.cpp
    src/ring_buffer.cpp
    src/message_queue.cpp
)

target_include_directories(mq PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)

# ==================== 单元测试 ====================
add_executable(unit_test test/unit_test.cpp)
target_link_libraries(unit_test PRIVATE mq)
if(NOT MSVC)
    target_link_libraries(unit_test PRIVATE pthread)
endif()

# ==================== 性能压测 ====================
add_executable(benchmark test/benchmark.cpp)
target_link_libraries(benchmark PRIVATE mq)
if(NOT MSVC)
    target_link_libraries(benchmark PRIVATE pthread)
endif()

# ==================== MPMC演示 ====================
add_executable(demo_mpmc test/demo_mpmc.cpp)
target_link_libraries(demo_mpmc PRIVATE mq)
if(NOT MSVC)
    target_link_libraries(demo_mpmc PRIVATE pthread)
endif()

# ==================== 三种消费模式对比 ====================
add_executable(demo_modes test/demo_modes.cpp)
target_link_libraries(demo_modes PRIVATE mq)
if(NOT MSVC)
    target_link_libraries(demo_modes PRIVATE pthread)
endif()

# ==================== 便捷目标 ====================
add_custom_target(test
    COMMAND unit_test
    DEPENDS unit_test
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running unit tests..."
)

add_custom_target(bench
    COMMAND benchmark 5
    DEPENDS benchmark
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running quick benchmark (scale=5)..."
)

add_custom_target(bench-full
    COMMAND benchmark 1
    DEPENDS benchmark
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running full benchmark..."
)

add_custom_target(demo
    COMMAND demo_mpmc 4 4 100000 128
    DEPENDS demo_mpmc
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running MPMC demo..."
)

add_custom_target(modes
    COMMAND demo_modes 50000 128 64
    DEPENDS demo_modes
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running consumption modes comparison..."
)

add_custom_target(all_targets
    DEPENDS unit_test benchmark demo_mpmc demo_modes
    COMMENT "Building all targets..."
)
