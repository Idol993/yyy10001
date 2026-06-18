/**
 * @file demo_modes.cpp
 * @brief Three consumption modes comparison demo for MessageQueue
 *
 * Runs all three consumption modes sequentially on the same workload
 * and prints a side-by-side comparison table:
 *   Mode 1: pop_blocking(timeout_ns)  - blocking with timeout
 *   Mode 2: pop_try()                 - non-blocking poll (spin + cpu_pause)
 *   Mode 3: pop_batch(vec, max, tout) - batch fetch
 *
 * Usage: demo_modes [msgs_per_producer] [msg_size] [batch_size]
 * Defaults: 50000 128 64
 */

#include "mq/message_queue.h"
#include "mq/memory_pool.h"
#include "mq/platform.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

static constexpr std::uint32_t MAGIC      = 0xDEADBEEF;
static constexpr std::size_t   HEADER_SZ  = sizeof(std::uint64_t) + sizeof(std::uint32_t);
static constexpr int           NUM_PROD   = 4;
static constexpr int           NUM_CONS   = 4;
static constexpr std::size_t   CAPACITY   = 65536;

struct Config {
    std::uint64_t msgs_per_producer = 50000;
    std::size_t   msg_size          = 128;
    std::size_t   batch_size        = 64;
};

struct ModeResult {
    std::uint64_t total_consumed = 0;
    std::uint64_t total_produced = 0;
    std::uint64_t lost_count     = 0;
    std::uint64_t corrupted      = 0;
    std::uint64_t empty_polls    = 0;
    double        wall_sec       = 0.0;
    double        throughput_qps = 0.0;
    double        avg_lat_us     = 0.0;
    double        p99_lat_us     = 0.0;
    double        success_rate   = 0.0;
};

static void fill_message(std::uint8_t* buf, std::size_t size, std::uint64_t seq) {
    std::memcpy(buf, &seq, sizeof(seq));
    std::uint32_t magic = MAGIC;
    std::memcpy(buf + sizeof(seq), &magic, sizeof(magic));
    for (std::size_t i = HEADER_SZ; i < size; ++i) {
        buf[i] = static_cast<std::uint8_t>(seq & 0xFF);
    }
}

static bool verify_message(const std::uint8_t* buf, std::size_t size, std::uint64_t seq) {
    std::uint64_t got_seq;
    std::memcpy(&got_seq, buf, sizeof(got_seq));
    if (got_seq != seq) return false;

    std::uint32_t got_magic;
    std::memcpy(&got_magic, buf + sizeof(got_seq), sizeof(got_magic));
    if (got_magic != MAGIC) return false;

    for (std::size_t i = HEADER_SZ; i < size; ++i) {
        if (buf[i] != static_cast<std::uint8_t>(seq & 0xFF)) return false;
    }
    return true;
}

static void print_thin_sep() {
    std::printf("───────────────────────────────────────────────────────────────────────────────\n");
}

static void print_thick_sep() {
    std::printf("═══════════════════════════════════════════════════════════════════════════════\n");
}

static void run_producers(mq::MessageQueue& mq,
                          std::atomic<std::uint64_t>& global_seq,
                          std::atomic<std::uint64_t>& produced_count,
                          std::atomic<bool>& start_flag,
                          const Config& cfg) {
    std::vector<std::thread> threads;
    for (int t = 0; t < NUM_PROD; ++t) {
        threads.emplace_back([&, t]() {
            (void)t;
            while (!start_flag.load(std::memory_order_acquire)) {}

            for (std::uint64_t i = 0; i < cfg.msgs_per_producer; ++i) {
                std::uint64_t seq = global_seq.fetch_add(1, std::memory_order_relaxed);

                mq::MessageBuilder builder(cfg.msg_size,
                                           static_cast<std::uint32_t>(seq & 0xFFFF));
                fill_message(builder.data(), cfg.msg_size, seq);

                while (!mq.publish(std::move(builder), 5ULL * 1000 * 1000 * 1000)) {
                    mq::MessageBuilder b2(cfg.msg_size,
                                          static_cast<std::uint32_t>(seq & 0xFFFF));
                    fill_message(b2.data(), cfg.msg_size, seq);
                    builder = std::move(b2);
                }

                produced_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& th : threads) th.join();
}

static ModeResult run_mode_blocking(const Config& cfg) {
    const std::uint64_t total_msgs =
        static_cast<std::uint64_t>(NUM_PROD) * cfg.msgs_per_producer;

    mq::MessageQueue mq({CAPACITY, "mode_blocking"});

    std::atomic<std::uint64_t> global_seq{0};
    std::atomic<std::uint64_t> produced_count{0};
    std::atomic<bool> prod_done{false};
    std::atomic<bool> start_flag{false};

    std::vector<std::atomic<bool>> seq_seen(total_msgs);
    for (auto& s : seq_seen) s.store(false, std::memory_order_relaxed);

    std::vector<std::vector<std::uint64_t>> latency_samples(NUM_CONS);
    for (auto& v : latency_samples) v.reserve(total_msgs / NUM_CONS / 64 + 1024);

    std::atomic<std::uint64_t> consumed_count{0};
    std::atomic<std::uint64_t> corrupted{0};

    std::vector<std::thread> cons_threads;
    for (int t = 0; t < NUM_CONS; ++t) {
        cons_threads.emplace_back([&, t]() {
            auto& my_lat = latency_samples[t];
            std::uint64_t local_cnt = 0;

            while (true) {
                mq::MessageView view;
                bool got = mq.pop_blocking(view, 50ULL * 1000 * 1000);

                if (got) {
                    ++local_cnt;
                    consumed_count.fetch_add(1, std::memory_order_relaxed);

                    if (view.size() >= HEADER_SZ && view.data() != nullptr) {
                        std::uint64_t seq;
                        std::memcpy(&seq, view.data(), sizeof(seq));

                        if (seq < total_msgs) {
                            seq_seen[seq].store(true, std::memory_order_relaxed);
                            if (!verify_message(view.data(), view.size(), seq)) {
                                corrupted.fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                    }

                    if ((local_cnt & 63) == 0) {
                        my_lat.push_back(view.e2e_latency_ns);
                    }
                } else {
                    if (prod_done.load(std::memory_order_acquire) && mq.empty()) {
                        break;
                    }
                }
            }
        });
    }

    const auto t_start = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    run_producers(mq, global_seq, produced_count, start_flag, cfg);
    prod_done.store(true, std::memory_order_release);

    for (auto& th : cons_threads) th.join();
    const auto t_end = std::chrono::steady_clock::now();

    ModeResult res;
    res.wall_sec = std::chrono::duration<double>(t_end - t_start).count();
    res.total_produced = produced_count.load();
    res.total_consumed = consumed_count.load();
    res.corrupted = corrupted.load();

    std::uint64_t seen_count = 0;
    for (std::uint64_t i = 0; i < total_msgs; ++i) {
        if (seq_seen[i].load(std::memory_order_relaxed)) ++seen_count;
    }
    res.lost_count = total_msgs - seen_count;

    std::vector<std::uint64_t> all_lat;
    for (auto& v : latency_samples) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    if (!all_lat.empty()) {
        std::uint64_t sum = 0;
        for (auto v : all_lat) sum += v;
        res.avg_lat_us = (sum / 1000.0) / static_cast<double>(all_lat.size());
        std::size_t p99_idx = std::min(all_lat.size() - 1,
            static_cast<std::size_t>(all_lat.size() * 0.99));
        res.p99_lat_us = all_lat[p99_idx] / 1000.0;
    }

    res.throughput_qps = res.wall_sec > 0 ? (res.total_consumed / res.wall_sec) : 0.0;
    res.success_rate = res.total_produced > 0
        ? (res.total_consumed * 100.0 / res.total_produced) : 0.0;
    res.empty_polls = 0;

    return res;
}

static ModeResult run_mode_try(const Config& cfg) {
    const std::uint64_t total_msgs =
        static_cast<std::uint64_t>(NUM_PROD) * cfg.msgs_per_producer;

    mq::MessageQueue mq({CAPACITY, "mode_try"});

    std::atomic<std::uint64_t> global_seq{0};
    std::atomic<std::uint64_t> produced_count{0};
    std::atomic<bool> prod_done{false};
    std::atomic<bool> start_flag{false};

    std::vector<std::atomic<bool>> seq_seen(total_msgs);
    for (auto& s : seq_seen) s.store(false, std::memory_order_relaxed);

    std::vector<std::vector<std::uint64_t>> latency_samples(NUM_CONS);
    for (auto& v : latency_samples) v.reserve(total_msgs / NUM_CONS / 64 + 1024);

    std::atomic<std::uint64_t> consumed_count{0};
    std::atomic<std::uint64_t> corrupted{0};
    std::atomic<std::uint64_t> empty_polls{0};

    std::vector<std::thread> cons_threads;
    for (int t = 0; t < NUM_CONS; ++t) {
        cons_threads.emplace_back([&, t]() {
            auto& my_lat = latency_samples[t];
            std::uint64_t local_cnt = 0;
            std::uint64_t local_empty = 0;

            while (true) {
                mq::MessageView view;
                bool got = mq.pop_try(view);

                if (got) {
                    ++local_cnt;
                    consumed_count.fetch_add(1, std::memory_order_relaxed);

                    if (view.size() >= HEADER_SZ && view.data() != nullptr) {
                        std::uint64_t seq;
                        std::memcpy(&seq, view.data(), sizeof(seq));

                        if (seq < total_msgs) {
                            seq_seen[seq].store(true, std::memory_order_relaxed);
                            if (!verify_message(view.data(), view.size(), seq)) {
                                corrupted.fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                    }

                    if ((local_cnt & 63) == 0) {
                        my_lat.push_back(view.e2e_latency_ns);
                    }
                } else {
                    ++local_empty;
                    mq::cpu_pause();

                    if (prod_done.load(std::memory_order_acquire) && mq.empty()) {
                        break;
                    }
                }
            }

            empty_polls.fetch_add(local_empty, std::memory_order_relaxed);
        });
    }

    const auto t_start = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    run_producers(mq, global_seq, produced_count, start_flag, cfg);
    prod_done.store(true, std::memory_order_release);

    for (auto& th : cons_threads) th.join();
    const auto t_end = std::chrono::steady_clock::now();

    ModeResult res;
    res.wall_sec = std::chrono::duration<double>(t_end - t_start).count();
    res.total_produced = produced_count.load();
    res.total_consumed = consumed_count.load();
    res.corrupted = corrupted.load();
    res.empty_polls = empty_polls.load();

    std::uint64_t seen_count = 0;
    for (std::uint64_t i = 0; i < total_msgs; ++i) {
        if (seq_seen[i].load(std::memory_order_relaxed)) ++seen_count;
    }
    res.lost_count = total_msgs - seen_count;

    std::vector<std::uint64_t> all_lat;
    for (auto& v : latency_samples) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    if (!all_lat.empty()) {
        std::uint64_t sum = 0;
        for (auto v : all_lat) sum += v;
        res.avg_lat_us = (sum / 1000.0) / static_cast<double>(all_lat.size());
        std::size_t p99_idx = std::min(all_lat.size() - 1,
            static_cast<std::size_t>(all_lat.size() * 0.99));
        res.p99_lat_us = all_lat[p99_idx] / 1000.0;
    }

    res.throughput_qps = res.wall_sec > 0 ? (res.total_consumed / res.wall_sec) : 0.0;
    res.success_rate = res.total_produced > 0
        ? (res.total_consumed * 100.0 / res.total_produced) : 0.0;

    return res;
}

static ModeResult run_mode_batch(const Config& cfg) {
    const std::uint64_t total_msgs =
        static_cast<std::uint64_t>(NUM_PROD) * cfg.msgs_per_producer;

    mq::MessageQueue mq({CAPACITY, "mode_batch"});

    std::atomic<std::uint64_t> global_seq{0};
    std::atomic<std::uint64_t> produced_count{0};
    std::atomic<bool> prod_done{false};
    std::atomic<bool> start_flag{false};

    std::vector<std::atomic<bool>> seq_seen(total_msgs);
    for (auto& s : seq_seen) s.store(false, std::memory_order_relaxed);

    std::vector<std::vector<std::uint64_t>> latency_samples(NUM_CONS);
    for (auto& v : latency_samples) v.reserve(total_msgs / NUM_CONS / 64 + 1024);

    std::atomic<std::uint64_t> consumed_count{0};
    std::atomic<std::uint64_t> corrupted{0};

    std::vector<std::thread> cons_threads;
    for (int t = 0; t < NUM_CONS; ++t) {
        cons_threads.emplace_back([&, t]() {
            auto& my_lat = latency_samples[t];
            std::uint64_t local_cnt = 0;
            std::vector<mq::MessageView> batch;
            batch.reserve(cfg.batch_size);

            while (true) {
                std::size_t n = mq.pop_batch(batch, cfg.batch_size,
                                             10ULL * 1000 * 1000);

                if (n > 0) {
                    for (std::size_t i = 0; i < n; ++i) {
                        ++local_cnt;
                        consumed_count.fetch_add(1, std::memory_order_relaxed);

                        const auto& view = batch[i];
                        if (view.size() >= HEADER_SZ && view.data() != nullptr) {
                            std::uint64_t seq;
                            std::memcpy(&seq, view.data(), sizeof(seq));

                            if (seq < total_msgs) {
                                seq_seen[seq].store(true, std::memory_order_relaxed);
                                if (!verify_message(view.data(), view.size(), seq)) {
                                    corrupted.fetch_add(1, std::memory_order_relaxed);
                                }
                            }
                        }

                        if ((local_cnt & 63) == 0) {
                            my_lat.push_back(view.e2e_latency_ns);
                        }
                    }
                } else {
                    if (prod_done.load(std::memory_order_acquire) && mq.empty()) {
                        break;
                    }
                }

                batch.clear();
            }
        });
    }

    const auto t_start = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    run_producers(mq, global_seq, produced_count, start_flag, cfg);
    prod_done.store(true, std::memory_order_release);

    for (auto& th : cons_threads) th.join();
    const auto t_end = std::chrono::steady_clock::now();

    ModeResult res;
    res.wall_sec = std::chrono::duration<double>(t_end - t_start).count();
    res.total_produced = produced_count.load();
    res.total_consumed = consumed_count.load();
    res.corrupted = corrupted.load();

    std::uint64_t seen_count = 0;
    for (std::uint64_t i = 0; i < total_msgs; ++i) {
        if (seq_seen[i].load(std::memory_order_relaxed)) ++seen_count;
    }
    res.lost_count = total_msgs - seen_count;

    std::vector<std::uint64_t> all_lat;
    for (auto& v : latency_samples) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    if (!all_lat.empty()) {
        std::uint64_t sum = 0;
        for (auto v : all_lat) sum += v;
        res.avg_lat_us = (sum / 1000.0) / static_cast<double>(all_lat.size());
        std::size_t p99_idx = std::min(all_lat.size() - 1,
            static_cast<std::size_t>(all_lat.size() * 0.99));
        res.p99_lat_us = all_lat[p99_idx] / 1000.0;
    }

    res.throughput_qps = res.wall_sec > 0 ? (res.total_consumed / res.wall_sec) : 0.0;
    res.success_rate = res.total_produced > 0
        ? (res.total_consumed * 100.0 / res.total_produced) : 0.0;
    res.empty_polls = 0;

    return res;
}

static void print_mode_detail(const char* mode_name, const ModeResult& r) {
    std::printf("\n  [%s Mode Results]\n", mode_name);
    print_thin_sep();
    std::printf("  %-30s %llu\n", "Total Produced",  (unsigned long long)r.total_produced);
    std::printf("  %-30s %llu\n", "Total Consumed",  (unsigned long long)r.total_consumed);
    std::printf("  %-30s %.2f%%\n",   "Success Rate",    r.success_rate);
    std::printf("  %-30s %llu\n", "Lost Packets",    (unsigned long long)r.lost_count);
    std::printf("  %-30s %llu\n", "Corrupted",       (unsigned long long)r.corrupted);
    std::printf("  %-30s %.0f msgs/sec\n", "Throughput",  r.throughput_qps);
    std::printf("  %-30s %.2f us\n",     "Avg Latency",   r.avg_lat_us);
    std::printf("  %-30s %.2f us\n",     "P99 Latency",   r.p99_lat_us);
    std::printf("  %-30s %llu\n", "Empty Polls",     (unsigned long long)r.empty_polls);
    std::printf("  %-30s %.3f sec\n",    "Wall Time",     r.wall_sec);
    print_thin_sep();
}

static void print_comparison_table(const ModeResult& blocking,
                                   const ModeResult& try_mode,
                                   const ModeResult& batch) {
    std::printf("\n");
    print_thick_sep();
    std::printf("  %-16s │ %12s │ %14s │ %11s │ %11s │ %12s │ %10s\n",
                "Mode", "Total Msgs", "Throughput(QPS)", "Avg Lat(us)",
                "P99 Lat(us)", "Empty Polls", "Succ Rate");
    print_thick_sep();

    auto print_row = [](const char* name, const ModeResult& r) {
        std::printf("  %-16s │ %12llu │ %14.0f │ %9.2f us │ %9.2f us │ %12llu │ %9.2f%%\n",
                    name,
                    (unsigned long long)r.total_consumed,
                    r.throughput_qps,
                    r.avg_lat_us,
                    r.p99_lat_us,
                    (unsigned long long)r.empty_polls,
                    r.success_rate);
    };

    print_row("pop_blocking", blocking);
    print_row("pop_try",      try_mode);
    print_row("pop_batch",    batch);
    print_thick_sep();
}

static void print_memory_pool_stats() {
    auto& pool = mq::MemoryPool::instance();

    std::printf("\n[MemoryPool Slab Stats]\n");
    for (std::size_t i = 0; i < mq::MemoryPool::SLAB_CLASSES; ++i) {
        std::printf("  Slab cls%zu (%5zuB): inuse=%zu  free=%zu\n",
            i, mq::MemoryPool::SLAB_SIZES[i],
            pool.slab_alloc_count(i), pool.slab_free_count(i));
    }
    std::printf("  Big blocks: %zu  Total bytes: %zu (%.2f MB)\n",
        pool.big_block_count(),
        pool.total_bytes_used(),
        pool.total_bytes_used() / 1024.0 / 1024.0);

    bool leak_detected = false;
    for (std::size_t i = 0; i < mq::MemoryPool::SLAB_CLASSES; ++i) {
        if (pool.slab_alloc_count(i) > pool.slab_free_count(i)) {
            leak_detected = true;
            break;
        }
    }
    if (pool.big_block_count() > 0) leak_detected = true;

    std::printf("\n[Memory Leak Check]\n");
    if (leak_detected) {
        std::printf("  WARNING: Potential memory leak detected!\n");
        std::printf("  Some slabs or big blocks were not returned to the pool.\n");
    } else {
        std::printf("  PASS: No memory leaks detected.\n");
        std::printf("  All slabs freed, no big blocks remaining.\n");
    }

    pool.shutdown();
}

int main(int argc, char** argv) {
    Config cfg;
    if (argc > 1) cfg.msgs_per_producer = std::strtoull(argv[1], nullptr, 10);
    if (argc > 2) cfg.msg_size          = std::strtoull(argv[2], nullptr, 10);
    if (argc > 3) cfg.batch_size         = std::strtoull(argv[3], nullptr, 10);

    if (cfg.msgs_per_producer < 1 || cfg.msg_size < HEADER_SZ || cfg.batch_size < 1) {
        std::fprintf(stderr,
            "Invalid arguments. msg_size must be >= %zu, batch_size >= 1\n",
            HEADER_SZ);
        return 1;
    }

    const std::uint64_t total_msgs =
        static_cast<std::uint64_t>(NUM_PROD) * cfg.msgs_per_producer;

    std::printf("\n");
    std::printf("╔══════════════════════════════════════════════════════════════════════╗\n");
    std::printf("║        Three Consumption Modes Comparison - MessageQueue Demo       ║\n");
    std::printf("╚══════════════════════════════════════════════════════════════════════╝\n\n");
    std::printf("  Producers         : %d\n", NUM_PROD);
    std::printf("  Consumers         : %d\n", NUM_CONS);
    std::printf("  Msgs/producer     : %llu\n", (unsigned long long)cfg.msgs_per_producer);
    std::printf("  Total messages    : %llu\n", (unsigned long long)total_msgs);
    std::printf("  Message size      : %zu bytes\n", cfg.msg_size);
    std::printf("  Batch size        : %zu\n", cfg.batch_size);
    std::printf("  Queue capacity    : %zu\n", CAPACITY);
    std::printf("  CPU threads       : %u\n\n", std::thread::hardware_concurrency());

    std::printf("━━━ Mode 1: pop_blocking (timeout=50ms) ━━━\n");
    ModeResult r_blocking = run_mode_blocking(cfg);
    print_mode_detail("pop_blocking", r_blocking);

    std::printf("\n━━━ Mode 2: pop_try (spin + cpu_pause) ━━━\n");
    ModeResult r_try = run_mode_try(cfg);
    print_mode_detail("pop_try", r_try);

    std::printf("\n━━━ Mode 3: pop_batch (batch=%zu, timeout=10ms) ━━━\n", cfg.batch_size);
    ModeResult r_batch = run_mode_batch(cfg);
    print_mode_detail("pop_batch", r_batch);

    print_comparison_table(r_blocking, r_try, r_batch);

    print_memory_pool_stats();

    bool overall_pass = (r_blocking.lost_count == 0 && r_blocking.corrupted == 0)
                      && (r_try.lost_count == 0 && r_try.corrupted == 0)
                      && (r_batch.lost_count == 0 && r_batch.corrupted == 0);
    std::printf("\n[Overall Result] %s\n\n", overall_pass ? "PASS" : "FAIL");

    return overall_pass ? 0 : 1;
}
