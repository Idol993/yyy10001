#ifndef MQ_PLATFORM_H
#define MQ_PLATFORM_H

#include <cstddef>
#include <cstdlib>
#include <cstdint>

namespace mq {

/**
 * @brief 平台抽象层 - 屏蔽 x86_64/aarch64/Windows/Linux 差异
 *
 * 统一提供：
 *   1. aligned_alloc / aligned_free  （MSVC vs POSIX）
 *   2. cpu_pause                     （_mm_pause vs isb vs yield）
 *   3. 编译器屏障                    （compiler fence）
 */

// ==================== 对齐内存分配 ====================
#if defined(_MSC_VER)
    // MSVC: _aligned_malloc / _aligned_free
    inline void* aligned_alloc_wrapper(std::size_t alignment, std::size_t size) {
        return _aligned_malloc(size, alignment);
    }
    inline void aligned_free_wrapper(void* ptr) noexcept {
        _aligned_free(ptr);
    }
#else
    // GCC/Clang: std::aligned_alloc (C++17) 或 posix_memalign
    #if __cplusplus >= 201703L
        inline void* aligned_alloc_wrapper(std::size_t alignment, std::size_t size) {
            // std::aligned_alloc requires size to be a multiple of alignment
            const std::size_t aligned = (size + alignment - 1) & ~(alignment - 1);
            return std::aligned_alloc(alignment, aligned);
        }
    #else
        inline void* aligned_alloc_wrapper(std::size_t alignment, std::size_t size) {
            void* ptr = nullptr;
            posix_memalign(&ptr, alignment, size);
            return ptr;
        }
    #endif
    inline void aligned_free_wrapper(void* ptr) noexcept {
        std::free(ptr);
    }
#endif

// ==================== CPU pause 指令 ====================
/**
 * cpu_pause: 在自旋锁退避循环中使用
 *   x86_64 : _mm_pause() — 提示CPU当前在自旋等待，降低功耗和总线流量
 *   aarch64: isb 指令 — 指令同步屏障，同等效果
 *   其他   : std::this_thread::yield() — OS调度让步
 */
inline void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
    #if defined(_MSC_VER)
        _mm_pause();
    #else
        __asm__ __volatile__("pause" ::: "memory");
    #endif
#elif defined(__aarch64__) || defined(_M_ARM64)
    #if defined(_MSC_VER)
        __isb(_ARM64_BARRIER_SY);
    #else
        __asm__ __volatile__("isb" ::: "memory");
    #endif
#else
    // 未知架构：编译时无法调用this_thread::yield（需#include <thread>）
    // 使用编译器屏障代替，避免引入头文件依赖
    __asm__ __volatile__("" ::: "memory");
#endif
}

// ==================== 编译器屏障 ====================
inline void compiler_barrier() noexcept {
    __asm__ __volatile__("" ::: "memory");
}

} // namespace mq

#endif // MQ_PLATFORM_H
