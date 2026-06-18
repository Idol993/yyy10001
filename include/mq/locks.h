#ifndef MQ_LOCKS_H
#define MQ_LOCKS_H

#include "mq/platform.h"
#include <atomic>
#include <cstdint>
#include <thread>

namespace mq {

constexpr std::size_t CACHE_LINE_SIZE = 64;

/**
 * @brief 轻量级TAS自旋锁，指数退避策略
 *
 * 锁设计：
 * 1. 使用 std::atomic<bool> 实现 Test-And-Set 语义
 * 2. 指数退避：循环 1→2→4→...→MAX_BACKOFF 次 cpu_pause，降低总线竞争
 * 3. acquire/release 内存序：临界区内指令不越过锁边界
 * 4. 适用场景：临界区极短（<100ns），例如环形缓冲区指针更新
 * 5. 与互斥锁区别：无OS上下文切换，纯用户态自旋，适合高频短持有
 *
 * 退避策略说明：
 *   round=0 : 不退避（低竞争快路径）
 *   round=N : pause 2^min(N, MAX_BACKOFF_SHIFT) 次
 *   round>12 : 额外 yield（让OS调度，防止饿死）
 */
class alignas(CACHE_LINE_SIZE) SpinLock {
public:
    SpinLock() noexcept = default;
    ~SpinLock() = default;
    SpinLock(const SpinLock&) = delete;
    SpinLock& operator=(const SpinLock&) = delete;

    inline void lock() noexcept {
        for (std::uint32_t round = 0; ; ++round) {
            if (!locked_.load(std::memory_order_relaxed) &&
                !locked_.exchange(true, std::memory_order_acquire)) {
                return;
            }
            for (std::uint32_t i = 0; i < (1u << std::min(round, MAX_BACKOFF_SHIFT)); ++i) {
                cpu_pause();
            }
            if (round > MAX_BACKOFF_SHIFT + 4) {
                std::this_thread::yield();
            }
        }
    }

    inline bool try_lock() noexcept {
        return !locked_.load(std::memory_order_relaxed) &&
               !locked_.exchange(true, std::memory_order_acquire);
    }

    inline void unlock() noexcept {
        locked_.store(false, std::memory_order_release);
    }

private:
    static constexpr std::uint32_t MAX_BACKOFF_SHIFT = 8;

    alignas(CACHE_LINE_SIZE) std::atomic<bool> locked_{false};
    char padding_[CACHE_LINE_SIZE - sizeof(std::atomic<bool>)];
};

/**
 * @brief 读写自旋锁 - 分层锁策略核心
 *
 * 状态编码（32位原子变量）：
 *   Bit 31        : 写锁持有标记 (WRITER_BIT)
 *   Bit 30        : 写锁等待标记 (WRITER_WAITING) - 防止写饥饿
 *   Bits 0-29     : 读锁持有计数 (MAX_READERS = 2^30-1)
 *
 * 关键优化：
 * 1. 读路径纯 load 检查 → 成功读则 CAS 计数，失败时仅循环重读（无写总线）
 *    避免所有读者同时 CAS 导致的惊群缓存失效风暴
 * 2. 写者优先：WRITER_WAITING 置位后新读者被阻塞，写饥饿风险降低
 * 3. 写锁释放使用 release 语义 + 清零 WRITER_BIT + WRITER_WAITING
 * 4. 指数退避在读写路径均启用，退避参数与 SpinLock 复用
 *
 * 分层锁使用模式：
 *   - 全局队列元信息（容量、活跃标志）：RWSpinLock 共享读/独占写
 *   - 单槽位数据写入：SpinLock 保护（极短临界区）
 */
class alignas(CACHE_LINE_SIZE) RWSpinLock {
public:
    static constexpr std::uint32_t WRITER_BIT     = 1u << 31;
    static constexpr std::uint32_t WRITER_WAITING = 1u << 30;
    static constexpr std::uint32_t READER_MASK    = WRITER_WAITING - 1u;
    static constexpr std::uint32_t MAX_READERS    = READER_MASK;

    RWSpinLock() noexcept = default;
    ~RWSpinLock() = default;
    RWSpinLock(const RWSpinLock&) = delete;
    RWSpinLock& operator=(const RWSpinLock&) = delete;

    inline void lock_shared() noexcept {
        for (std::uint32_t round = 0; ; ++round) {
            std::uint32_t state = state_.load(std::memory_order_acquire);
            if (!(state & (WRITER_BIT | WRITER_WAITING))) {
                if (state_.compare_exchange_weak(state, state + 1,
                        std::memory_order_acquire, std::memory_order_relaxed)) {
                    return;
                }
                continue;
            }
            for (std::uint32_t i = 0; i < (1u << std::min(round, 8u)); ++i) {
                cpu_pause();
            }
        }
    }

    inline bool try_lock_shared() noexcept {
        std::uint32_t state = state_.load(std::memory_order_acquire);
        if (state & (WRITER_BIT | WRITER_WAITING)) return false;
        return state_.compare_exchange_strong(state, state + 1,
                std::memory_order_acquire, std::memory_order_relaxed);
    }

    inline void unlock_shared() noexcept {
        state_.fetch_sub(1, std::memory_order_release);
    }

    inline void lock() noexcept {
        for (std::uint32_t round = 0; ; ++round) {
            std::uint32_t state = state_.load(std::memory_order_acquire);

            if (!(state & WRITER_WAITING)) {
                if (!state_.compare_exchange_weak(state, state | WRITER_WAITING,
                        std::memory_order_acquire, std::memory_order_relaxed)) {
                    continue;
                }
                state |= WRITER_WAITING;
            }

            if ((state & READER_MASK) == 0 && !(state & WRITER_BIT)) {
                std::uint32_t desired = WRITER_BIT;
                if (state_.compare_exchange_weak(state, desired,
                        std::memory_order_acquire, std::memory_order_relaxed)) {
                    return;
                }
                continue;
            }

            for (std::uint32_t i = 0; i < (1u << std::min(round, 10u)); ++i) {
                cpu_pause();
            }
        }
    }

    inline bool try_lock() noexcept {
        std::uint32_t state = state_.load(std::memory_order_acquire);
        if ((state & READER_MASK) != 0 || (state & WRITER_BIT)) return false;
        std::uint32_t desired = WRITER_BIT;
        return state_.compare_exchange_strong(state, desired,
                std::memory_order_acquire, std::memory_order_relaxed);
    }

    inline void unlock() noexcept {
        state_.fetch_and(~WRITER_BIT, std::memory_order_release);
    }

private:
    alignas(CACHE_LINE_SIZE) std::atomic<std::uint32_t> state_{0};
    char padding_[CACHE_LINE_SIZE - sizeof(std::atomic<std::uint32_t>)];
};

template <typename LockT>
class LockGuard {
public:
    explicit LockGuard(LockT& lock) noexcept : lock_(lock) { lock_.lock(); }
    ~LockGuard() noexcept { lock_.unlock(); }
    LockGuard(const LockGuard&) = delete;
    LockGuard& operator=(const LockGuard&) = delete;
private:
    LockT& lock_;
};

template <typename LockT>
class SharedLockGuard {
public:
    explicit SharedLockGuard(LockT& lock) noexcept : lock_(lock) { lock_.lock_shared(); }
    ~SharedLockGuard() noexcept { lock_.unlock_shared(); }
    SharedLockGuard(const SharedLockGuard&) = delete;
    SharedLockGuard& operator=(const SharedLockGuard&) = delete;
private:
    LockT& lock_;
};

} // namespace mq

#endif // MQ_LOCKS_H
