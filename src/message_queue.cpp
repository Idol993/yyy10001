#include "mq/message_queue.h"
#include <stdexcept>

namespace mq {

MessageQueue::MessageQueue(const Config& cfg)
    : name_(cfg.name),
      ring_(new RingBuffer(cfg.capacity)) {
    if (cfg.capacity == 0) {
        throw std::invalid_argument("MessageQueue capacity must be > 0");
    }
}

MessageQueue::~MessageQueue() {
    LockGuard<RWSpinLock> wlock(meta_lock_);
    active_ = false;
    // ring_ 析构会自动释放所有未消费载荷（见 RingBuffer dtor）
}

// ==================== 生产者 ====================

bool MessageQueue::publish(MessageBuilder&& builder, std::uint64_t timeout_ns) {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    if (!active_) return false;

    void* ptr = builder.release();
    if (!ptr) return false;

    const std::size_t size = builder.size();
    const std::uint32_t topic = builder.topic_id();
    const auto ts = std::chrono::steady_clock::now();

    if (timeout_ns == 0) {
        // 无限等待
        return ring_->push(ptr, size, topic, ts, 0);
    }
    return ring_->push(ptr, size, topic, ts, timeout_ns);
}

bool MessageQueue::publish_copy(const void* data, std::size_t size,
                                std::uint32_t topic_id,
                                std::uint64_t timeout_ns) {
    if (!data && size > 0) return false;
    try {
        MessageBuilder builder(size, topic_id);
        if (size > 0) {
            std::memcpy(builder.data(), data, size);
        }
        return publish(std::move(builder), timeout_ns);
    } catch (...) {
        return false;
    }
}

// ==================== 消费者 ====================

void MessageQueue::slot_to_view(const MessageSlot& slot, MessageView& view) {
    view.payload = MemoryPool::make_shared_view(slot.payload_ptr, slot.payload_size);
    view.size = slot.payload_size;
    view.topic_id = slot.topic_id;
    view.produce_ts = slot.produce_ts;
    const auto now = std::chrono::steady_clock::now();
    view.e2e_latency_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - slot.produce_ts).count());
    // slot.payload_ptr 的引用计数由 shared_ptr 管理（make_shared_view 已 add_ref），
    // 此处再调用一次 release 抵消 slot 自身的引用（push时的初始ref）
    MemoryPool::release(slot.payload_ptr);
}

bool MessageQueue::pop_blocking(MessageView& out, std::uint64_t timeout_ns) {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    if (!active_) return false;

    MessageSlot slot;
    if (!ring_->pop(slot, timeout_ns)) {
        return false;
    }
    slot_to_view(slot, out);
    return true;
}

bool MessageQueue::pop_try(MessageView& out) {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    if (!active_) return false;

    MessageSlot slot;
    if (!ring_->try_pop(slot)) {
        return false;
    }
    slot_to_view(slot, out);
    return true;
}

std::size_t MessageQueue::pop_batch(std::vector<MessageView>& out,
                                    std::size_t max_count,
                                    std::uint64_t timeout_ns) {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    if (!active_ || max_count == 0) return 0;

    std::vector<MessageSlot> slots(max_count);
    const std::size_t got = ring_->pop_batch(slots.data(), max_count, timeout_ns);
    if (got == 0) return 0;

    out.reserve(out.size() + got);
    for (std::size_t i = 0; i < got; ++i) {
        MessageView view;
        slot_to_view(slots[i], view);
        out.push_back(std::move(view));
    }
    return got;
}

// ==================== 状态查询 ====================

std::size_t MessageQueue::size() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return ring_->size();
}

std::size_t MessageQueue::capacity() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return ring_->capacity();
}

bool MessageQueue::empty() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return ring_->empty();
}

bool MessageQueue::full() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return ring_->full();
}

std::uint64_t MessageQueue::total_pushed() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return ring_->total_pushed();
}

std::uint64_t MessageQueue::total_popped() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return ring_->total_popped();
}

std::string MessageQueue::name() const {
    SharedLockGuard<RWSpinLock> rlock(meta_lock_);
    return name_;
}

MessageQueue::MemoryStats MessageQueue::memory_stats() const {
    MemoryStats stats{};
    MemoryPool& pool = MemoryPool::instance();
    for (std::size_t i = 0; i < 5; ++i) {
        stats.slab_alloc_counts[i] = pool.slab_alloc_count(i);
        stats.slab_free_counts[i]  = pool.slab_free_count(i);
    }
    stats.big_block_count = pool.big_block_count();
    stats.total_bytes = pool.total_bytes_used();
    return stats;
}

} // namespace mq
