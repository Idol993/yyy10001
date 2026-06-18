#include "mq/ring_buffer.h"
#include "mq/platform.h"
#include <thread>

namespace mq {

RingBuffer::RingBuffer(std::size_t capacity)
    : capacity_(next_power_of_2(capacity)),
      slots_(new MessageSlot[capacity_]) {
    for (std::size_t i = 0; i < capacity_; ++i) {
        slots_[i].seq.store(static_cast<std::uint64_t>(i), std::memory_order_relaxed);
        slots_[i].payload_ptr = nullptr;
        slots_[i].payload_size = 0;
        slots_[i].topic_id = 0;
    }
}

RingBuffer::~RingBuffer() {
    const std::uint64_t h = head_.load(std::memory_order_relaxed);
    const std::uint64_t t = tail_.load(std::memory_order_relaxed);
    for (std::uint64_t pos = h; pos < t; ++pos) {
        MessageSlot& s = slots_[pos & mask()];
        if (s.payload_ptr) {
            MemoryPool::release(s.payload_ptr);
            s.payload_ptr = nullptr;
        }
    }
}

bool RingBuffer::try_push(void* payload_ptr, std::size_t payload_size,
                          std::uint32_t topic_id, Timestamp ts) noexcept {
    LockGuard<SpinLock> guard(producer_lock_);
    const std::uint64_t pos = tail_.load(std::memory_order_relaxed);

    if (!slot_ready_for_write(pos)) {
        return false;
    }

    MessageSlot& slot = slots_[pos & mask()];
    slot.payload_ptr  = payload_ptr;
    slot.payload_size = payload_size;
    slot.topic_id     = topic_id;
    slot.produce_ts   = ts;

    slot.seq.store(pos + 1, std::memory_order_release);
    tail_.store(pos + 1, std::memory_order_release);
    total_pushed_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

bool RingBuffer::push(void* payload_ptr, std::size_t payload_size,
                      std::uint32_t topic_id, Timestamp ts,
                      std::uint64_t timeout_ns) noexcept {
    using clk = std::chrono::steady_clock;
    const auto deadline = (timeout_ns > 0)
        ? clk::now() + std::chrono::nanoseconds(timeout_ns)
        : clk::time_point::max();

    std::uint32_t round = 0;
    while (true) {
        if (try_push(payload_ptr, payload_size, topic_id, ts)) {
            return true;
        }
        if (timeout_ns > 0 && clk::now() >= deadline) {
            return false;
        }
        ++round;
        const std::uint32_t backoff = 1u << std::min(round, 10u);
        for (std::uint32_t i = 0; i < backoff; ++i) {
            cpu_pause();
        }
        if ((round & 0x3FF) == 0) {
            std::this_thread::yield();
        }
    }
}

bool RingBuffer::try_pop(MessageSlot& out) noexcept {
    LockGuard<SpinLock> guard(consumer_lock_);
    const std::uint64_t pos = head_.load(std::memory_order_relaxed);

    if (!slot_ready_for_read(pos)) {
        return false;
    }

    MessageSlot& slot = slots_[pos & mask()];
    out.payload_ptr  = slot.payload_ptr;
    out.payload_size = slot.payload_size;
    out.topic_id     = slot.topic_id;
    out.produce_ts   = slot.produce_ts;

    slot.payload_ptr = nullptr;
    slot.seq.store(pos + capacity_, std::memory_order_release);
    head_.store(pos + 1, std::memory_order_release);
    total_popped_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

bool RingBuffer::pop(MessageSlot& out, std::uint64_t timeout_ns) noexcept {
    using clk = std::chrono::steady_clock;
    const auto deadline = (timeout_ns > 0)
        ? clk::now() + std::chrono::nanoseconds(timeout_ns)
        : clk::time_point::max();

    std::uint32_t round = 0;
    while (true) {
        if (try_pop(out)) {
            return true;
        }
        if (timeout_ns > 0 && clk::now() >= deadline) {
            return false;
        }
        ++round;
        const std::uint32_t backoff = 1u << std::min(round, 10u);
        for (std::uint32_t i = 0; i < backoff; ++i) {
            cpu_pause();
        }
        if ((round & 0x3FF) == 0) {
            std::this_thread::yield();
        }
    }
}

std::size_t RingBuffer::pop_batch(MessageSlot* out, std::size_t max_count,
                                  std::uint64_t timeout_ns) noexcept {
    if (!out || max_count == 0) return 0;

    std::size_t got = 0;
    if (!pop(out[0], timeout_ns)) {
        return 0;
    }
    got = 1;

    {
        LockGuard<SpinLock> guard(consumer_lock_);
        while (got < max_count) {
            const std::uint64_t pos = head_.load(std::memory_order_relaxed);
            if (!slot_ready_for_read(pos)) break;

            MessageSlot& slot = slots_[pos & mask()];
            out[got].payload_ptr  = slot.payload_ptr;
            out[got].payload_size = slot.payload_size;
            out[got].topic_id     = slot.topic_id;
            out[got].produce_ts   = slot.produce_ts;

            slot.payload_ptr = nullptr;
            slot.seq.store(pos + capacity_, std::memory_order_release);
            head_.store(pos + 1, std::memory_order_release);
            total_popped_.fetch_add(1, std::memory_order_relaxed);
            ++got;
        }
    }
    return got;
}

} // namespace mq
