#include "mq/memory_tracker.h"
#include <cstdlib>
#include <sstream>
#include <iomanip>

namespace mq {

MemoryTracker& MemoryTracker::instance() {
    static MemoryTracker tracker;
    return tracker;
}

MemoryTracker::~MemoryTracker() {
    std::string report;
    if (check_leaks(report)) {
        // 泄漏检测输出到stderr，不依赖任何外部日志库
        std::fprintf(stderr, "[MemoryTracker] Leaks detected on exit:\n%s", report.c_str());
    }
}

void* MemoryTracker::allocate(std::size_t size, const char* file, int line) {
    void* ptr = std::malloc(size);
    if (!ptr) {
        throw std::bad_alloc();
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        allocations_[ptr] = {
            size,
            file,
            line,
            std::chrono::steady_clock::now()
        };
    }

    const std::size_t current = current_usage_.fetch_add(size, std::memory_order_relaxed) + size;
    std::size_t peak = peak_usage_.load(std::memory_order_relaxed);
    while (current > peak && !peak_usage_.compare_exchange_weak(peak, current, std::memory_order_relaxed)) {
        // CAS重试直到成功或峰值被更新为更大值
    }
    total_allocs_.fetch_add(1, std::memory_order_relaxed);
    return ptr;
}

void MemoryTracker::deallocate(void* ptr) noexcept {
    if (!ptr) return;

    std::size_t size = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = allocations_.find(ptr);
        if (it != allocations_.end()) {
            size = it->second.size;
            allocations_.erase(it);
        }
    }

    if (size > 0) {
        current_usage_.fetch_sub(size, std::memory_order_relaxed);
        total_frees_.fetch_add(1, std::memory_order_relaxed);
    }
    std::free(ptr);
}

bool MemoryTracker::check_leaks(std::string& report) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (allocations_.empty()) {
        report = "[MemoryTracker] No memory leaks detected.\n";
        return false;
    }

    std::ostringstream oss;
    oss << "[MemoryTracker] ====== Memory Leak Report ======\n";
    oss << "Total leaked allocations: " << allocations_.size() << "\n";
    std::size_t total_leaked = 0;

    std::size_t count = 0;
    for (const auto& [ptr, info] : allocations_) {
        total_leaked += info.size;
        if (count++ < 50) {
            oss << "  [" << count << "] addr=" << ptr
                << " size=" << info.size << " bytes"
                << " at " << (info.file ? info.file : "unknown")
                << ":" << info.line << "\n";
        }
    }
    if (allocations_.size() > 50) {
        oss << "  ... (" << (allocations_.size() - 50) << " more entries omitted)\n";
    }
    oss << "Total leaked bytes: " << total_leaked << " ("
        << std::fixed << std::setprecision(2) << (total_leaked / 1024.0 / 1024.0) << " MB)\n";
    oss << "==================================\n";
    report = oss.str();
    return true;
}

std::size_t MemoryTracker::current_usage() const noexcept {
    return current_usage_.load(std::memory_order_relaxed);
}

std::size_t MemoryTracker::peak_usage() const noexcept {
    return peak_usage_.load(std::memory_order_relaxed);
}

std::size_t MemoryTracker::total_allocs() const noexcept {
    return total_allocs_.load(std::memory_order_relaxed);
}

std::size_t MemoryTracker::total_frees() const noexcept {
    return total_frees_.load(std::memory_order_relaxed);
}

void MemoryTracker::reset_stats() noexcept {
    current_usage_.store(0, std::memory_order_relaxed);
    peak_usage_.store(0, std::memory_order_relaxed);
    total_allocs_.store(0, std::memory_order_relaxed);
    total_frees_.store(0, std::memory_order_relaxed);
}

} // namespace mq

#if defined(MQ_ENABLE_MEMORY_TRACKER)
void* operator new(std::size_t size, const char* file, int line) {
    return mq::MemoryTracker::instance().allocate(size, file, line);
}

void* operator new[](std::size_t size, const char* file, int line) {
    return mq::MemoryTracker::instance().allocate(size, file, line);
}

void operator delete(void* ptr) noexcept {
    mq::MemoryTracker::instance().deallocate(ptr);
}

void operator delete[](void* ptr) noexcept {
    mq::MemoryTracker::instance().deallocate(ptr);
}

void operator delete(void* ptr, std::size_t) noexcept {
    mq::MemoryTracker::instance().deallocate(ptr);
}

void operator delete[](void* ptr, std::size_t) noexcept {
    mq::MemoryTracker::instance().deallocate(ptr);
}

void operator delete(void* ptr, const char*, int) noexcept {
    mq::MemoryTracker::instance().deallocate(ptr);
}

void operator delete[](void* ptr, const char*, int) noexcept {
    mq::MemoryTracker::instance().deallocate(ptr);
}
#endif
