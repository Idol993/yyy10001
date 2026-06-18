#include "mq/message_queue.h"
#include "mq/locks.h"
#include "mq/memory_pool.h"
#include "mq/platform.h"
#include <atomic>
#include <thread>
#include <vector>
#include <string>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cassert>
#include <cmath>
#include <chrono>
#include <algorithm>
#include <random>

static int g_total = 0;
static int g_passed = 0;
static int g_failed = 0;

#define TEST_CASE(name) \
    do { \
        ++g_total; \
        std::printf("  [TEST] %-50s ", name); \
        std::fflush(stdout); \
        try {

#define TEST_END \
            std::printf("PASS\n"); \
            ++g_passed; \
        } catch (const std::exception& e) { \
            std::printf("FAIL - %s\n", e.what()); \
            ++g_failed; \
        } catch (...) { \
            std::printf("FAIL - unknown exception\n"); \
            ++g_failed; \
        } \
    } while (0)

#define ASSERT_TRUE(cond) \
    do { if (!(cond)) { throw std::runtime_error("ASSERT_TRUE failed: " #cond); } } while(0)

#define ASSERT_EQ(a, b) \
    do { auto _a = (a); auto _b = (b); if (!(_a == _b)) { \
        char _buf[256]; std::snprintf(_buf, sizeof(_buf), \
            "ASSERT_EQ failed: " #a "(%lld) != " #b "(%lld)", \
            (long long)_a, (long long)_b); \
        throw std::runtime_error(_buf); } } while(0)

// ======== 1. SpinLock ========
void test_spinlock_basic() {
    TEST_CASE("SpinLock: basic lock/unlock");
    mq::SpinLock lock;
    ASSERT_TRUE(lock.try_lock());
    lock.unlock();
    ASSERT_TRUE(lock.try_lock());
    lock.unlock();
    TEST_END;
}

void test_spinlock_concurrent() {
    TEST_CASE("SpinLock: 8 threads counter (no lost updates)");
    mq::SpinLock lock;
    std::atomic<std::uint64_t> counter{0};
    constexpr int NTHREADS = 8;
    constexpr int ITERS = 100000;
    std::vector<std::thread> threads;
    for (int i = 0; i < NTHREADS; ++i) {
        threads.emplace_back([&]() {
            for (int j = 0; j < ITERS; ++j) {
                mq::LockGuard<mq::SpinLock> g(lock);
                counter.store(counter.load(std::memory_order_relaxed) + 1,
                              std::memory_order_relaxed);
            }
        });
    }
    for (auto& t : threads) t.join();
    ASSERT_EQ(counter.load(), (std::uint64_t)(NTHREADS * ITERS));
    TEST_END;
}

// ======== 2. RWSpinLock ========
void test_rwlock_shared() {
    TEST_CASE("RWSpinLock: multiple readers coexist");
    mq::RWSpinLock rw;
    ASSERT_TRUE(rw.try_lock_shared());
    ASSERT_TRUE(rw.try_lock_shared());
    rw.unlock_shared();
    rw.unlock_shared();
    TEST_END;
}

void test_rwlock_exclusive_blocks_readers() {
    TEST_CASE("RWSpinLock: write blocks read");
    mq::RWSpinLock rw;
    rw.lock();
    std::atomic<bool> reader_entered{false};
    std::thread reader([&]() {
        if (rw.try_lock_shared()) {
            reader_entered.store(true);
            rw.unlock_shared();
        }
    });
    reader.join();
    ASSERT_TRUE(!reader_entered.load());
    rw.unlock();
    TEST_END;
}

// ======== 3. MemoryPool ========
void test_memory_pool_slab_alloc_free() {
    TEST_CASE("MemoryPool: small slab alloc (64B~16KB) + refcount");
    auto& pool = mq::MemoryPool::instance();

    void* p1 = pool.allocate(32);
    void* p2 = pool.allocate(200);
    void* p3 = pool.allocate(800);
    void* p4 = pool.allocate(3000);
    void* p5 = pool.allocate(10000);
    ASSERT_TRUE(p1 && p2 && p3 && p4 && p5);

    std::memset(p1, 0xAA, 32);
    std::memset(p2, 0xBB, 200);
    std::memset(p3, 0xCC, 800);
    std::memset(p4, 0xDD, 3000);
    std::memset(p5, 0xEE, 10000);

    mq::MemoryPool::add_ref(p1);
    mq::MemoryPool::release(p1);
    mq::MemoryPool::release(p1);
    mq::MemoryPool::release(p2);
    mq::MemoryPool::release(p3);
    mq::MemoryPool::release(p4);
    mq::MemoryPool::release(p5);

    void* p1_again = pool.allocate(32);
    ASSERT_TRUE(p1_again != nullptr);
    mq::MemoryPool::release(p1_again);
    TEST_END;
}

void test_memory_pool_big_block() {
    TEST_CASE("MemoryPool: big block (>16KB) alloc/free");
    auto& pool = mq::MemoryPool::instance();
    const std::size_t BIG = 1024 * 1024;
    void* p = pool.allocate(BIG);
    ASSERT_TRUE(p != nullptr);
    std::memset(p, 0x5A, BIG);
    ASSERT_EQ(static_cast<unsigned char*>(p)[0], 0x5A);
    ASSERT_EQ(static_cast<unsigned char*>(p)[BIG - 1], 0x5A);
    mq::MemoryPool::release(p);
    TEST_END;
}

void test_memory_pool_16mb_boundary() {
    TEST_CASE("MemoryPool: 16MB max payload boundary");
    auto& pool = mq::MemoryPool::instance();
    bool threw = false;
    try {
        pool.allocate(16ull * 1024 * 1024 + 1);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    ASSERT_TRUE(threw);

    void* p = pool.allocate(16ull * 1024 * 1024);
    ASSERT_TRUE(p != nullptr);
    static_cast<unsigned char*>(p)[0] = 0x11;
    static_cast<unsigned char*>(p)[16ull*1024*1024 - 1] = 0x22;
    mq::MemoryPool::release(p);
    TEST_END;
}

void test_memory_pool_zero_copy_ptr_consistency() {
    TEST_CASE("MemoryPool: zero-copy ptr consistency (shared_ptr view)");
    auto& pool = mq::MemoryPool::instance();
    void* p = pool.allocate(128);
    ASSERT_TRUE(p != nullptr);
    std::uint8_t* raw = static_cast<std::uint8_t*>(p);
    raw[0] = 0xAB;
    raw[127] = 0xCD;

    auto view = mq::MemoryPool::make_shared_view(p, 128);
    ASSERT_TRUE(view.get() == raw);
    ASSERT_EQ(view.get()[0], 0xAB);
    ASSERT_EQ(view.get()[127], 0xCD);

    view.reset();

    auto view2 = mq::MemoryPool::make_shared_view(p, 128);
    ASSERT_TRUE(view2.get() == raw);
    view2.reset();

    mq::MemoryPool::release(p);
    TEST_END;
}

// ======== 4. RingBuffer ========
void test_ring_buffer_full_empty() {
    TEST_CASE("RingBuffer: full/empty boundary (capacity 4)");
    mq::RingBuffer rb(4);
    ASSERT_EQ(rb.capacity(), (std::size_t)4);
    ASSERT_TRUE(rb.empty());
    ASSERT_TRUE(!rb.full());

    auto ts = std::chrono::steady_clock::now();
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(rb.try_push(nullptr, i, 0, ts));
    }
    ASSERT_TRUE(rb.full());
    ASSERT_EQ(rb.size(), (std::size_t)4);
    ASSERT_TRUE(!rb.try_push(nullptr, 99, 0, ts));

    mq::MessageSlot s;
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(rb.try_pop(s));
        ASSERT_EQ(s.payload_size, (std::size_t)i);
    }
    ASSERT_TRUE(rb.empty());
    ASSERT_TRUE(!rb.try_pop(s));
    TEST_END;
}

// ======== 5. MessageQueue three modes ========
void test_mq_publish_copy_pop_try() {
    TEST_CASE("MessageQueue: publish_copy + pop_try");
    mq::MessageQueue mq({16, "ut1"});
    const char* msg = "hello mq";
    ASSERT_TRUE(mq.publish_copy(msg, std::strlen(msg) + 1, 7));
    ASSERT_EQ(mq.size(), (std::size_t)1);

    mq::MessageView view;
    ASSERT_TRUE(mq.pop_try(view));
    ASSERT_TRUE(!view.empty());
    ASSERT_EQ(view.size, std::strlen(msg) + 1);
    ASSERT_EQ(view.topic_id, (std::uint32_t)7);
    ASSERT_EQ(std::strcmp(reinterpret_cast<const char*>(view.data()), msg), 0);
    ASSERT_TRUE(mq.empty());
    TEST_END;
}

void test_mq_blocking_timeout() {
    TEST_CASE("MessageQueue: pop_blocking timeout returns false");
    mq::MessageQueue mq({16, "ut2"});
    mq::MessageView view;
    const auto t0 = std::chrono::steady_clock::now();
    bool got = mq.pop_blocking(view, 50 * 1000 * 1000);
    const auto t1 = std::chrono::steady_clock::now();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
    ASSERT_TRUE(!got);
    ASSERT_TRUE(elapsed >= 30);
    TEST_END;
}

void test_mq_batch() {
    TEST_CASE("MessageQueue: pop_batch returns multiple messages");
    mq::MessageQueue mq({64, "ut3"});
    for (int i = 0; i < 10; ++i) {
        char buf[16];
        std::snprintf(buf, sizeof(buf), "msg_%d", i);
        mq.publish_copy(buf, std::strlen(buf) + 1, (std::uint32_t)i);
    }
    std::vector<mq::MessageView> views;
    const std::size_t got = mq.pop_batch(views, 5);
    ASSERT_EQ(got, (std::size_t)5);
    ASSERT_EQ(views.size(), (std::size_t)5);
    for (int i = 0; i < 5; ++i) {
        char expected[16];
        std::snprintf(expected, sizeof(expected), "msg_%d", i);
        ASSERT_EQ(std::strcmp(reinterpret_cast<const char*>(views[i].data()), expected), 0);
        ASSERT_EQ(views[i].topic_id, (std::uint32_t)i);
    }
    ASSERT_EQ(mq.size(), (std::size_t)5);
    std::vector<mq::MessageView> views2;
    const std::size_t got2 = mq.pop_batch(views2, 100);
    ASSERT_EQ(got2, (std::size_t)5);
    ASSERT_TRUE(mq.empty());
    TEST_END;
}

// ======== 6. MPMC integrity (fixed: no dangling pointer on retry) ========
void test_mpmc_integrity() {
    TEST_CASE("MPMC: 4P4C integrity checksum (no dangling retry)");
    constexpr int PRODUCERS = 4;
    constexpr int CONSUMERS = 4;
    constexpr int MSGS_PER_PRODUCER = 50000;
    constexpr std::uint32_t MAGIC = 0xDEADBEEF;

    mq::MessageQueue mq({1 << 15, "mpmc_test"});

    std::mt19937 rng(42);
    std::atomic<std::uint64_t> global_seq{0};
    std::atomic<std::uint64_t> prod_total{0};
    std::atomic<bool> prod_done{false};

    auto producer = [&](int) {
        std::uint64_t local_sum = 0;
        for (int i = 0; i < MSGS_PER_PRODUCER; ++i) {
            const std::size_t sz = (rng() % 800) + 32;
            const std::uint64_t seq = global_seq.fetch_add(1, std::memory_order_relaxed);
            mq::MessageBuilder builder(sz);
            std::uint8_t* data = builder.data();
            std::memcpy(data, &seq, sizeof(seq));
            std::memcpy(data + 8, &MAGIC, sizeof(MAGIC));
            std::uint8_t fill[8];
            std::memcpy(fill, &seq, 8);
            for (std::size_t j = 12; j < sz; ++j) {
                data[j] = fill[j & 7];
            }
            const std::uint32_t crc = (std::uint32_t)(seq * 2654435761ULL);
            if (!mq.publish(std::move(builder), 1000 * 1000 * 1000)) {
                break;
            }
            local_sum += crc;
        }
        prod_total.fetch_add(local_sum, std::memory_order_relaxed);
    };

    std::atomic<std::uint64_t> cons_sum{0};
    std::atomic<std::uint64_t> cons_count{0};
    std::atomic<std::uint64_t> cons_bad{0};

    auto consumer = [&](int) {
        std::uint64_t local_sum = 0;
        std::uint64_t local_cnt = 0;
        std::uint64_t local_bad = 0;
        std::vector<mq::MessageView> batch;
        while (true) {
            batch.clear();
            const std::size_t got = mq.pop_batch(batch, 64, 100 * 1000 * 1000);
            if (got == 0) {
                if (prod_done.load() && mq.empty()) break;
                continue;
            }
            for (auto& view : batch) {
                if (view.size < 12) { ++local_bad; continue; }
                const std::uint8_t* d = view.data();
                std::uint64_t seq = 0;
                std::uint32_t magic = 0;
                std::memcpy(&seq, d, 8);
                std::memcpy(&magic, d + 8, 4);
                if (magic != MAGIC) { ++local_bad; continue; }
                std::uint8_t fill[8];
                std::memcpy(fill, &seq, 8);
                bool ok = true;
                for (std::size_t j = 12; j < view.size; ++j) {
                    if (d[j] != fill[j & 7]) { ok = false; break; }
                }
                if (!ok) { ++local_bad; continue; }
                local_sum += (std::uint32_t)(seq * 2654435761ULL);
                ++local_cnt;
            }
        }
        cons_sum.fetch_add(local_sum, std::memory_order_relaxed);
        cons_count.fetch_add(local_cnt, std::memory_order_relaxed);
        cons_bad.fetch_add(local_bad, std::memory_order_relaxed);
    };

    std::vector<std::thread> pthreads, cthreads;
    for (int i = 0; i < PRODUCERS; ++i) pthreads.emplace_back(producer, i);
    for (int i = 0; i < CONSUMERS; ++i) cthreads.emplace_back(consumer, i);
    for (auto& t : pthreads) t.join();
    prod_done.store(true);
    for (auto& t : cthreads) t.join();

    ASSERT_EQ(cons_count.load(), (std::uint64_t)(PRODUCERS * MSGS_PER_PRODUCER));
    ASSERT_EQ(cons_bad.load(), (std::uint64_t)0);
    ASSERT_EQ(cons_sum.load(), prod_total.load());
    ASSERT_TRUE(mq.empty());
    TEST_END;
}

// ======== 7. Zero-copy address verify ========
void test_zero_copy_address_verify() {
    TEST_CASE("Zero-copy: producer write addr == consumer read addr");
    mq::MessageQueue mq({16, "zcpy"});
    void* saved_addr = nullptr;
    std::size_t saved_size = 0;
    {
        mq::MessageBuilder builder(100);
        saved_addr = builder.data();
        saved_size = builder.size();
        std::uint8_t* p = builder.data();
        for (int i = 0; i < 100; ++i) p[i] = (std::uint8_t)i;
        ASSERT_TRUE(mq.publish(std::move(builder)));
    }
    mq::MessageView view;
    ASSERT_TRUE(mq.pop_try(view));
    ASSERT_TRUE((void*)view.data() == saved_addr);
    ASSERT_EQ(view.size, saved_size);
    for (int i = 0; i < 100; ++i) {
        ASSERT_EQ(view.data()[i], (std::uint8_t)i);
    }
    TEST_END;
}

// ======== 8. Memory leak verification ========
void test_memory_leak_verification() {
    TEST_CASE("Memory: no leak after queue destroy + pool shutdown");
    {
        mq::MessageQueue mq({1024, "leak_test"});
        for (int i = 0; i < 1000; ++i) {
            mq::MessageBuilder builder(64);
            std::uint8_t* p = builder.data();
            std::memset(p, 0xAA, 64);
            mq.publish(std::move(builder));
        }
        mq::MessageView view;
        while (mq.pop_try(view)) {}
    }

    auto& pool = mq::MemoryPool::instance();
    bool leak = false;
    for (std::size_t i = 0; i < 5; ++i) {
        if (pool.slab_alloc_count(i) > 0) leak = true;
    }
    if (pool.big_block_count() > 0) leak = true;
    ASSERT_TRUE(!leak);
    TEST_END;
}

// ======== entry ========
int main() {
    std::printf("==== MQ Unit Tests ====\n\n");
    std::printf("--- Lock Tests ---\n");
    test_spinlock_basic();
    test_spinlock_concurrent();
    test_rwlock_shared();
    test_rwlock_exclusive_blocks_readers();

    std::printf("\n--- MemoryPool Tests ---\n");
    test_memory_pool_slab_alloc_free();
    test_memory_pool_big_block();
    test_memory_pool_16mb_boundary();
    test_memory_pool_zero_copy_ptr_consistency();

    std::printf("\n--- RingBuffer Tests ---\n");
    test_ring_buffer_full_empty();

    std::printf("\n--- MessageQueue Tests ---\n");
    test_mq_publish_copy_pop_try();
    test_mq_blocking_timeout();
    test_mq_batch();

    std::printf("\n--- MPMC Integrity Tests ---\n");
    test_mpmc_integrity();
    test_zero_copy_address_verify();

    std::printf("\n--- Memory Leak Tests ---\n");
    test_memory_leak_verification();

    std::printf("\n--- Final Memory Report ---\n");
    auto& pool = mq::MemoryPool::instance();
    bool any_leak = false;
    for (std::size_t i = 0; i < 5; ++i) {
        const std::size_t inuse = pool.slab_alloc_count(i);
        const std::size_t free_cnt = pool.slab_free_count(i);
        const char* status = (inuse == 0) ? "OK" : "LEAK!";
        if (inuse > 0) any_leak = true;
        std::printf("  Slab[%zu] (%5zuB): inuse=%-6zu free=%-6zu %s\n",
            i, mq::MemoryPool::SLAB_SIZES[i], inuse, free_cnt, status);
    }
    std::size_t big = pool.big_block_count();
    if (big > 0) any_leak = true;
    std::printf("  Big blocks: %zu  %s\n", big, big == 0 ? "OK" : "LEAK!");
    std::printf("  Total bytes: %zu (%.2f MB)\n",
        pool.total_bytes_used(), pool.total_bytes_used() / 1024.0 / 1024.0);
    std::printf("  Result: %s\n", any_leak ? "*** LEAK DETECTED ***" : "ALL CLEAN");

    std::printf("\n==== Summary: %d/%d passed, %d failed ====\n",
                g_passed, g_total, g_failed);

    mq::MemoryPool::instance().shutdown();
    return (g_failed == 0) ? 0 : 1;
}
