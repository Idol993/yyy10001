#ifndef MQ_MEMORY_TRACKER_H
#define MQ_MEMORY_TRACKER_H

#include <cstddef>
#include <cstdint>
#include <atomic>
#include <mutex>
#include <unordered_map>
#include <string>
#include <chrono>

namespace mq {

/**
 * @brief 轻量级内存检测埋点模块
 *
 * 设计原理：
 * 1. 通过重载全局 new/delete 拦截所有堆内存分配/释放操作
 * 2. 记录每次分配的地址、大小、调用来源、时间戳
 * 3. 维护实时统计：总分配数、总释放数、当前活跃内存、峰值内存
 * 4. 退出时自动检测并报告内存泄漏
 * 5. 线程安全：分配记录用互斥锁，统计计数用原子变量
 */
class MemoryTracker {
public:
    struct AllocInfo {
        std::size_t size;
        const char* file;
        int line;
        std::chrono::steady_clock::time_point timestamp;
    };

    static MemoryTracker& instance();

    void* allocate(std::size_t size, const char* file, int line);
    void deallocate(void* ptr) noexcept;

    bool check_leaks(std::string& report);
    std::size_t current_usage() const noexcept;
    std::size_t peak_usage() const noexcept;
    std::size_t total_allocs() const noexcept;
    std::size_t total_frees() const noexcept;
    void reset_stats() noexcept;

private:
    MemoryTracker() = default;
    ~MemoryTracker();
    MemoryTracker(const MemoryTracker&) = delete;
    MemoryTracker& operator=(const MemoryTracker&) = delete;

    std::mutex mutex_;
    std::unordered_map<void*, AllocInfo> allocations_;

    std::atomic<std::size_t> current_usage_{0};
    std::atomic<std::size_t> peak_usage_{0};
    std::atomic<std::size_t> total_allocs_{0};
    std::atomic<std::size_t> total_frees_{0};
};

} // namespace mq

#define MQ_NEW new(__FILE__, __LINE__)
#define MQ_DELETE delete

#endif // MQ_MEMORY_TRACKER_H
