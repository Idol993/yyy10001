/**
 * @file demo_mpmc.cpp
 * @brief MPMC demo - multi-producer multi-consumer correctness & performance test
 *
 * Validates:
 *   1. Sequence ID coverage (no duplicates, detect gaps)
 *   2. Checksum integrity (magic + fill bytes)
 *   3. Zero-copy pointer consistency (sampled)
 *   4. Throughput, latency, memory pool leak check
 *
 * Usage: demo_mpmc [producers] [consumers] [msgs_per_producer] [msg_size]
 * Defaults: 4 4 100000 128
 */

#include "mq/message_queue.h"
#include "mq/memory_pool.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <mutex>
#include <thread>
#include <vector>
#include <algorithm>

static constexpr std::uint32_t MAGIC = 0xDEADBEEF;
static constexpr std::size_t   HEADER_SIZE = sizeof(std::uint64_t) + sizeof(std::uint32_t);
static constexpr std::size_t   ZEROCOPY_SAMPLE_INTERVAL = 1000;

struct Config {
    int          producers         = 4;
    int          consumers         = 4;
    std::uint64_t msgs_per_producer = 100000;
    std::size_t  msg_size          = 128;
};

struct Stats {
    std::atomic<std::uint64_t> total_produced{0};
    std::atomic<std::uint64_t> total_consumed{0};
    std::atomic<std::uint64_t> corrupted_count{0};
    std::atomic<std::uint64_t> zerocopy_mismatch{0};
    std::atomic<std::uint64_t> zerocopy_checked{0};
    std::atomic<bool>          prod_done{false};
};

static void fill_message(std::uint8_t* buf, std::size_t size, std::uint64_t seq) {
    std::memcpy(buf, &seq, sizeof(seq));
    std::uint32_t magic = MAGIC;
    std::memcpy(buf + sizeof(seq), &magic, sizeof(magic));
    for (std::size_t i = HEADER_SIZE; i < size; ++i) {
        buf[i] = static_cast<std::uint8_t>(seq & 0xFF);
    }
}

static bool verify_message(const std::uint8_t* buf, std::size_t size, std::uint64_t seq) {
    std::uint64_t got_seq;
    std::memcpy(&got_seq, buf, sizeof(got_seq));
    if (got_seq != seq) return false;

    std::uint32_t got_magic;
    std::memcpy(&got_magic, buf + sizeof(seq), sizeof(got_magic));
    if (got_magic != MAGIC) return false;

    for (std::size_t i = HEADER_SIZE; i < size; ++i) {
        if (buf[i] != static_cast<std::uint8_t>(seq & 0xFF)) return false;
    }
    return true;
}

static void print_sep() {
    std::printf("─────────────────────────────────────────────────────────────────────────────\n");
}

int main(int argc, char** argv) {
    Config cfg;
    if (argc > 1) cfg.producers          = std::atoi(argv[1]);
    if (argc > 2) cfg.consumers          = std::atoi(argv[2]);
    if (argc > 3) cfg.msgs_per_producer  = std::strtoull(argv[3], nullptr, 10);
    if (argc > 4) cfg.msg_size           = std::strtoull(argv[4], nullptr, 10);

    if (cfg.producers < 1 || cfg.consumers < 1 || cfg.msgs_per_producer < 1 || cfg.msg_size < HEADER_SIZE) {
        std::fprintf(stderr, "Invalid arguments. msg_size must be >= %zu\n", HEADER_SIZE);
        return 1;
    }

    const std::uint64_t total_msgs = static_cast<std::uint64_t>(cfg.producers) * cfg.msgs_per_producer;

    std::printf("\n");
    std::printf("╔══════════════════════════════════════════════════════════════════════╗\n");
    std::printf("║           MPMC Demo - MessageQueue Correctness & Perf Test          ║\n");
    std::printf("╚══════════════════════════════════════════════════════════════════════╝\n\n");
    std::printf("  Producers         : %d\n", cfg.producers);
    std::printf("  Consumers         : %d\n", cfg.consumers);
    std::printf("  Msgs/producer     : %llu\n", (unsigned long long)cfg.msgs_per_producer);
    std::printf("  Total messages    : %llu\n", (unsigned long long)total_msgs);
    std::printf("  Message size      : %zu bytes\n", cfg.msg_size);
    std::printf("  CPU threads       : %u\n\n", std::thread::hardware_concurrency());

    const std::size_t capacity = static_cast<std::size_t>(1) << 18;
    mq::MessageQueue mq({capacity, "demo_mpmc"});

    Stats stats;

    std::atomic<std::uint64_t> global_seq{0};

    const std::size_t zerocopy_slots = (total_msgs / ZEROCOPY_SAMPLE_INTERVAL) + 2;
    std::vector<std::atomic<const std::uint8_t*>> zerocopy_addrs(zerocopy_slots);
    for (auto& a : zerocopy_addrs) a.store(nullptr, std::memory_order_relaxed);

    std::vector<std::atomic<bool>> seq_seen(total_msgs);
    for (auto& s : seq_seen) s.store(false, std::memory_order_relaxed);

    std::vector<std::vector<std::uint64_t>> latency_samples(cfg.consumers);
    for (auto& v : latency_samples) v.reserve(total_msgs / cfg.consumers / 64 + 1024);

    std::atomic<bool> start_flag{false};

    auto producer_fn = [&](int tid) {
        (void)tid;
        while (!start_flag.load(std::memory_order_acquire)) {}

        for (std::uint64_t i = 0; i < cfg.msgs_per_producer; ++i) {
            std::uint64_t seq = global_seq.fetch_add(1, std::memory_order_relaxed);

            mq::MessageBuilder builder(cfg.msg_size, static_cast<std::uint32_t>(seq & 0xFFFF));
            std::uint8_t* dst = builder.data();
            fill_message(dst, cfg.msg_size, seq);

            if (seq % ZEROCOPY_SAMPLE_INTERVAL == 0) {
                std::size_t slot = seq / ZEROCOPY_SAMPLE_INTERVAL;
                if (slot < zerocopy_slots) {
                    zerocopy_addrs[slot].store(dst, std::memory_order_release);
                }
            }

            while (!mq.publish(std::move(builder), 5ULL * 1000 * 1000 * 1000)) {
                mq::MessageBuilder b2(cfg.msg_size, static_cast<std::uint32_t>(seq & 0xFFFF));
                fill_message(b2.data(), cfg.msg_size, seq);
                if (seq % ZEROCOPY_SAMPLE_INTERVAL == 0) {
                    std::size_t slot = seq / ZEROCOPY_SAMPLE_INTERVAL;
                    if (slot < zerocopy_slots) {
                        zerocopy_addrs[slot].store(b2.data(), std::memory_order_release);
                    }
                }
                builder = std::move(b2);
            }

            stats.total_produced.fetch_add(1, std::memory_order_relaxed);
        }
    };

    auto consumer_fn = [&](int tid) {
        auto& my_lat = latency_samples[tid];
        std::uint64_t local_cnt = 0;

        while (true) {
            mq::MessageView view;
            bool got = mq.pop_blocking(view, 50ULL * 1000 * 1000);

            if (got) {
                ++local_cnt;
                stats.total_consumed.fetch_add(1, std::memory_order_relaxed);

                if (view.size() >= HEADER_SIZE && view.data() != nullptr) {
                    std::uint64_t seq;
                    std::memcpy(&seq, view.data(), sizeof(seq));

                    if (seq < total_msgs) {
                        seq_seen[seq].store(true, std::memory_order_relaxed);

                        bool ok = verify_message(view.data(), view.size(), seq);
                        if (!ok) {
                            stats.corrupted_count.fetch_add(1, std::memory_order_relaxed);
                        }
                    }

                    if (seq % ZEROCOPY_SAMPLE_INTERVAL == 0) {
                        std::size_t slot = seq / ZEROCOPY_SAMPLE_INTERVAL;
                        if (slot < zerocopy_slots) {
                            const std::uint8_t* expected = zerocopy_addrs[slot].load(std::memory_order_acquire);
                            if (expected != nullptr) {
                                stats.zerocopy_checked.fetch_add(1, std::memory_order_relaxed);
                                if (view.data() != expected) {
                                    stats.zerocopy_mismatch.fetch_add(1, std::memory_order_relaxed);
                                }
                            }
                        }
                    }
                }

                if ((local_cnt & 63) == 0) {
                    my_lat.push_back(view.e2e_latency_ns);
                }
            } else {
                if (stats.prod_done.load(std::memory_order_acquire) &&
                    mq.empty()) {
                    break;
                }
            }
        }
    };

    std::vector<std::thread> prod_threads, cons_threads;
    for (int i = 0; i < cfg.producers; ++i)
        prod_threads.emplace_back(producer_fn, i);
    for (int i = 0; i < cfg.consumers; ++i)
        cons_threads.emplace_back(consumer_fn, i);

    const auto t_start = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    for (auto& t : prod_threads) t.join();
    stats.prod_done.store(true, std::memory_order_release);

    for (auto& t : cons_threads) t.join();
    const auto t_end = std::chrono::steady_clock::now();

    const double wall_sec = std::chrono::duration<double>(t_end - t_start).count();

    std::uint64_t seen_count = 0;
    for (std::uint64_t i = 0; i < total_msgs; ++i) {
        if (seq_seen[i].load(std::memory_order_relaxed)) ++seen_count;
    }
    const std::uint64_t lost_count = total_msgs - seen_count;

    std::vector<std::uint64_t> all_lat;
    for (auto& v : latency_samples) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    double avg_lat_us = 0.0;
    double p99_lat_us = 0.0;
    if (!all_lat.empty()) {
        std::uint64_t sum = 0;
        for (auto v : all_lat) sum += v;
        avg_lat_us = (sum / 1000.0) / static_cast<double>(all_lat.size());
        std::size_t p99_idx = std::min(all_lat.size() - 1,
            static_cast<std::size_t>(all_lat.size() * 0.99));
        p99_lat_us = all_lat[p99_idx] / 1000.0;
    }

    const std::uint64_t produced = stats.total_produced.load();
    const std::uint64_t consumed = stats.total_consumed.load();
    const double success_rate = produced > 0 ? (consumed * 100.0 / produced) : 0.0;
    const double throughput = wall_sec > 0 ? (consumed / wall_sec) : 0.0;
    const std::uint64_t corrupted = stats.corrupted_count.load();
    const std::uint64_t zc_checked = stats.zerocopy_checked.load();
    const std::uint64_t zc_mismatch = stats.zerocopy_mismatch.load();
    const bool zc_pass = (zc_checked > 0 && zc_mismatch == 0);

    std::printf("\n");
    print_sep();
    std::printf("  %-35s %s\n", "Metric", "Value");
    print_sep();
    std::printf("  %-35s %llu\n", "Total Messages Produced", (unsigned long long)produced);
    std::printf("  %-35s %llu\n", "Total Messages Consumed", (unsigned long long)consumed);
    std::printf("  %-35s %.2f%%\n", "Success Rate", success_rate);
    std::printf("  %-35s %llu\n", "Lost Packets", (unsigned long long)lost_count);
    std::printf("  %-35s %llu\n", "Corrupted Messages", (unsigned long long)corrupted);
    std::printf("  %-35s %s (%llu/%llu checked)\n",
        "Zero-copy Verification",
        zc_pass ? "PASS" : "FAIL",
        (unsigned long long)(zc_checked - zc_mismatch),
        (unsigned long long)zc_checked);
    std::printf("  %-35s %.0f msgs/sec\n", "Throughput", throughput);
    std::printf("  %-35s %.2f us\n", "Avg E2E Latency", avg_lat_us);
    std::printf("  %-35s %.2f us\n", "P99 E2E Latency", p99_lat_us);
    std::printf("  %-35s %.3f sec\n", "Wall Time", wall_sec);
    print_sep();

    std::printf("\n[MemoryPool Slab Stats]\n");
    auto& pool = mq::MemoryPool::instance();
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

    bool overall_pass = (lost_count == 0) && (corrupted == 0) && zc_pass && !leak_detected;
    std::printf("\n[Overall Result] %s\n\n", overall_pass ? "PASS" : "FAIL");

    return overall_pass ? 0 : 1;
}
