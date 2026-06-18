#ifndef MQ_RING_BUFFER_H
#define MQ_RING_BUFFER_H

#include "mq/message.h"
#include "mq/locks.h"
#include <atomic>
#include <cstdint>
#include <cstddef>
#include <memory>
#include <type_traits>

namespace mq {

/**
 * @brief 多生产者多消费者环形缓冲区
 *
 * 【缓存伪共享解决方案】
 *   核心原则：生产者只写 tail_，消费者只写 head_；两者分离到独立缓存行
 *   - head_ 及其上下文：CACHE_LINE_SIZE 对齐 + 尾部 padding
 *   - tail_ 及其上下文：CACHE_LINE_SIZE 对齐 + 尾部 padding
 *   - slots_ 数组：每个 MessageSlot 独立对齐缓存行（见 message.h）
 *   - 生产/消费分离锁：producer_lock_ / consumer_lock_ 各自独占缓存行
 *   即使所有CPU核同时运行，生产者写 tail_ 不会让消费者的 head_ 缓存行失效
 *
 * 【无锁CAS序列设计】
 *   采用 seq 奇偶标记 + CAS 指针推进双保险：
 *   1. slot.seq 在"空槽"时值 = 槽位索引 + 2k*capacity（偶数属性）
 *      slot.seq 在"满槽"时值 = 槽位索引 + 2k*capacity + 1（奇数属性）
 *   2. 生产者获得写位置 pos 后，等待 slots[pos%cap].seq == pos（表示上一轮已消费完毕，槽可写）
 *      写入后将 seq 改为 pos+1，标记为"满"
 *   3. 消费者获得读位置 pos 后，等待 slots[pos%cap].seq == pos+1（表示生产者已写入）
 *      读取后将 seq 改为 pos+capacity，标记为"下一轮可写"
 *   此机制彻底消除 ABA 问题，且无全局锁
 *
 * 【分层锁策略】
 *   - 生产者之间：SpinLock（极短临界区：CAS tail、拷贝三字段指针）
 *   - 消费者之间：SpinLock（极短临界区：CAS head、拷贝三字段指针）
 *   - 生产者与消费者之间：无锁！仅通过 seq 原子变量协调，读写路径完全独立
 *   => 生产消费并发度接近线性扩展
 *
 * 【容量约束】
 *   capacity 必须是 2 的幂，pos % capacity 可用位运算优化
 */
class RingBuffer {
public:
    /**
     * @param capacity 槽位数，必须为2的幂，内部向上取整
     */
    explicit RingBuffer(std::size_t capacity);
    ~RingBuffer();

    RingBuffer(const RingBuffer&) = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;

    /**
     * @brief 尝试写入一个消息（非阻塞）
     * @return true 成功，false 队列满
     */
    bool try_push(void* payload_ptr, std::size_t payload_size,
                  std::uint32_t topic_id, Timestamp ts) noexcept;

    /**
     * @brief 阻塞式写入（带超时，纳秒精度）
     * @param timeout_ns 0=无限等待，>0=最长等待纳秒数
     * @return true 成功，false 超时
     */
    bool push(void* payload_ptr, std::size_t payload_size,
              std::uint32_t topic_id, Timestamp ts,
              std::uint64_t timeout_ns) noexcept;

    /**
     * @brief 尝试读取一个消息（非阻塞轮询模式）
     * @return true 成功，false 队列空
     */
    bool try_pop(MessageSlot& out) noexcept;

    /**
     * @brief 阻塞式读取（超时阻塞模式）
     * @param timeout_ns 0=无限等待，>0=最长等待纳秒数
     * @return true 成功，false 超时
     */
    bool pop(MessageSlot& out, std::uint64_t timeout_ns) noexcept;

    /**
     * @brief 批量读取（批量拉取模式）
     * @param out 输出数组
     * @param max_count 最多读取多少条
     * @param timeout_ns 若队列为空时的单次等待（0=非阻塞立即返回）
     * @return 实际读取条数
     */
    std::size_t pop_batch(MessageSlot* out, std::size_t max_count,
                          std::uint64_t timeout_ns) noexcept;

    /** 队列当前元素数（近似值，无锁读取） */
    std::size_t size() const noexcept {
        const std::uint64_t t = tail_.load(std::memory_order_relaxed);
        const std::uint64_t h = head_.load(std::memory_order_relaxed);
        return (t >= h) ? (t - h) : 0;
    }

    /** 队列容量 */
    std::size_t capacity() const noexcept { return capacity_; }

    /** 是否为空 */
    bool empty() const noexcept { return size() == 0; }

    /** 是否为满 */
    bool full() const noexcept { return size() >= capacity_; }

    /** 总入队计数（原子） */
    std::uint64_t total_pushed() const noexcept { return total_pushed_.load(std::memory_order_relaxed); }
    /** 总出队计数（原子） */
    std::uint64_t total_popped() const noexcept { return total_popped_.load(std::memory_order_relaxed); }

private:
    static std::size_t next_power_of_2(std::size_t n) noexcept {
        std::size_t p = 1;
        while (p < n) p <<= 1;
        return p;
    }

    std::size_t mask() const noexcept { return capacity_ - 1; }

    /** 检查 pos 位置槽是否可写（seq匹配预期） */
    bool slot_ready_for_write(std::uint64_t pos) const noexcept {
        return slots_[pos & mask()].seq.load(std::memory_order_acquire) == pos;
    }
    /** 检查 pos 位置槽是否可读（seq匹配预期） */
    bool slot_ready_for_read(std::uint64_t pos) const noexcept {
        return slots_[pos & mask()].seq.load(std::memory_order_acquire) == (pos + 1);
    }

    // ========= 缓存行分离：消费者侧 =========
    alignas(CACHE_LINE_SIZE) std::atomic<std::uint64_t> head_{0};
    alignas(CACHE_LINE_SIZE) mutable SpinLock consumer_lock_;
    char pad_consumer_[CACHE_LINE_SIZE * 2]; // 与生产者侧彻底隔离

    // ========= 缓存行分离：生产者侧 =========
    alignas(CACHE_LINE_SIZE) std::atomic<std::uint64_t> tail_{0};
    alignas(CACHE_LINE_SIZE) mutable SpinLock producer_lock_;
    char pad_producer_[CACHE_LINE_SIZE * 2];

    // ========= 统计 =========
    alignas(CACHE_LINE_SIZE) std::atomic<std::uint64_t> total_pushed_{0};
    alignas(CACHE_LINE_SIZE) std::atomic<std::uint64_t> total_popped_{0};

    // ========= 常量 =========
    std::size_t capacity_;
    std::unique_ptr<MessageSlot[]> slots_;
};

} // namespace mq

#endif // MQ_RING_BUFFER_H
