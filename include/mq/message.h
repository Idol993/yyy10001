#ifndef MQ_MESSAGE_H
#define MQ_MESSAGE_H

#include "mq/memory_pool.h"
#include <cstdint>
#include <cstddef>
#include <memory>
#include <chrono>

namespace mq {

using Timestamp = std::chrono::steady_clock::time_point;

/**
 * @brief 消息元信息结构（存入环形缓冲区槽位）
 *
 * 【零拷贝原理说明】
 *   环形缓冲区槽位不保存实际消息载荷，仅保存：
 *     - payload_ptr : 指向 MemoryPool 分配的用户数据区（生产者直接写此地址）
 *     - payload_size: 实际载荷字节数
 *     - produce_ts  : 生产时间戳（用于延迟统计）
 *     - topic_id    : 主题标识（预留扩展）
 *   消费者通过 payload_ptr 直接访问原数据，引用计数由 shared_ptr 自动管理
 *   全程无 memcpy，仅指针+计数移动
 *
 * 【缓存伪共享防护】
 *   - Slot 大小强制对齐到 CACHE_LINE_SIZE
 *   - 即使连续槽位在同一数组，每个槽独占一缓存行，避免头尾更新竞争
 */
struct alignas(CACHE_LINE_SIZE) MessageSlot {
    // 有效标记（序列计数器低1位做奇偶标记，防止ABA问题）
    std::atomic<std::uint64_t> seq;
    // 用户载荷指针（来自 MemoryPool）
    void*           payload_ptr;
    // 载荷实际字节数
    std::size_t     payload_size;
    // 主题ID（预留）
    std::uint32_t   topic_id;
    // 生产时间戳
    Timestamp       produce_ts;
    // 填充到缓存行
    char _padding[CACHE_LINE_SIZE
        - sizeof(std::atomic<std::uint64_t>)
        - sizeof(void*)
        - sizeof(std::size_t)
        - sizeof(std::uint32_t)
        - sizeof(Timestamp)];
};

static_assert(sizeof(MessageSlot) == CACHE_LINE_SIZE,
              "MessageSlot must fit in one cache line");

/**
 * @brief 消费者可见的消息句柄（零拷贝视图）
 */
struct MessageView {
    // 载荷共享视图（引用计数自动管理，无拷贝）
    std::shared_ptr<const std::uint8_t> payload;
    // 载荷字节数
    std::size_t  size = 0;
    // 主题ID
    std::uint32_t topic_id = 0;
    // 生产时间戳
    Timestamp    produce_ts;
    // 端到端延迟（纳秒），消费时由队列填充
    std::uint64_t e2e_latency_ns = 0;

    const std::uint8_t* data() const noexcept { return payload.get(); }
    bool empty() const noexcept { return !payload || size == 0; }
};

/**
 * @brief 生产者可写的消息构造器（零拷贝写）
 */
class MessageBuilder {
public:
    /**
     * @brief 预分配指定大小的载荷缓冲区
     *        生产者直接调用 data() 写入，然后交给队列 publish
     */
    explicit MessageBuilder(std::size_t size, std::uint32_t topic = 0)
        : topic_id_(topic) {
        user_ptr_ = MemoryPool::instance().allocate(size);
        payload_size_ = size;
    }

    ~MessageBuilder() {
        if (user_ptr_ && !released_) {
            MemoryPool::release(user_ptr_);
        }
    }

    MessageBuilder(const MessageBuilder&) = delete;
    MessageBuilder& operator=(const MessageBuilder&) = delete;

    MessageBuilder(MessageBuilder&& other) noexcept
        : user_ptr_(other.user_ptr_), payload_size_(other.payload_size_),
          topic_id_(other.topic_id_), released_(other.released_) {
        other.user_ptr_ = nullptr;
        other.payload_size_ = 0;
        other.released_ = true;
    }

    /** 获取可写缓冲区指针（零拷贝写入） */
    std::uint8_t* data() noexcept { return reinterpret_cast<std::uint8_t*>(user_ptr_); }
    const std::uint8_t* data() const noexcept { return reinterpret_cast<const std::uint8_t*>(user_ptr_); }
    std::size_t size() const noexcept { return payload_size_; }

    /** 内部用：释放所有权给队列 */
    void* release() noexcept {
        released_ = true;
        return user_ptr_;
    }

    std::uint32_t topic_id() const noexcept { return topic_id_; }

private:
    void*        user_ptr_     = nullptr;
    std::size_t  payload_size_ = 0;
    std::uint32_t topic_id_    = 0;
    bool         released_     = false;
};

} // namespace mq

#endif // MQ_MESSAGE_H
