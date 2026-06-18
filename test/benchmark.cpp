/**
 * @file benchmark.cpp
 * @brief 百万级QPS性能压测工具 - 完整矩阵压测版
 *
 * 压测矩阵：
 *   Group 1: 不同消息大小 (64B / 256B / 1KB / 4KB / 16KB) × 4P4C
 *   Group 2: 不同线程数 (1P1C / 2P2C / 4P4C / 8P8C) × 64B
 *   Group 3: 批量消费模式对比 (per-msg / batch32 / batch128)
 *   Group 4: 端到端延迟微基准 (单线程乒乓 64B / 1KB / 4KB)
 *
 * 输出指标：QPS / Avg(us) / P50(us) / P99(us) / P999(us)
 */

#include "mq/message_queue.h"
#include "mq/platform.h"
#include <atomic>
#include <thread>
#include <vector>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <algorithm>
#include <random>
#include <string>
#include <cstdint>
#include <cmath>

struct BenchConfig {
    int producers = 4;
    int consumers = 4;
    std::size_t msg_size = 64;
    std::size_t capacity = 1 << 17;
    std::uint64_t total_msgs = 5000000;
    bool batch_mode = false;
    std::size_t batch_size = 32;
};

struct BenchResult {
    std::string name;
    double wall_sec = 0;
    double throughput_qps = 0;
    double avg_latency_us = 0;
    double p50_latency_us = 0;
    double p99_latency_us = 0;
    double p999_latency_us = 0;
    std::uint64_t total_msgs = 0;
};

static void print_sep() {
    std::printf("---------------------------------------------------------------------------------------\n");
}

static void print_header() {
    print_sep();
    std::printf("%-22s %10s %12s %10s %10s %10s %10s\n",
        "Scene", "Msgs", "QPS", "Avg(us)", "P50(us)", "P99(us)", "P999(us)");
    print_sep();
}

static void print_result(const BenchResult& r) {
    std::printf("%-22s %10llu %12.0f %10.2f %10.2f %10.2f %10.2f\n",
        r.name.c_str(),
        (unsigned long long)r.total_msgs,
        r.throughput_qps,
        r.avg_latency_us,
        r.p50_latency_us,
        r.p99_latency_us,
        r.p999_latency_us);
    print_sep();
}

static BenchResult run_benchmark(const std::string& name, const BenchConfig& cfg) {
    using namespace std::chrono;
    mq::MessageQueue mq({cfg.capacity, "bench_" + name});

    std::vector<std::uint8_t> pattern_buf(cfg.msg_size);
    std::mt19937 rng(12345);
    for (auto& b : pattern_buf) b = (std::uint8_t)(rng() & 0xFF);

    std::atomic<std::uint64_t> prod_seq{0};
    std::atomic<std::uint64_t> cons_count{0};
    std::atomic<bool> start_flag{false};
    std::atomic<bool> prod_done{false};

    constexpr std::size_t SAMPLE_MOD = 64;
    const std::size_t samples_expected =
        (cfg.total_msgs / SAMPLE_MOD) + cfg.consumers * 100;
    std::vector<std::vector<std::uint64_t>> lat_samples(cfg.consumers);
    for (auto& v : lat_samples) v.reserve(samples_expected / cfg.consumers + 1024);

    auto producer_fn = [&](int tid) {
        (void)tid;
        while (!start_flag.load(std::memory_order_acquire)) {}
        std::uint64_t local_seq;
        while ((local_seq = prod_seq.fetch_add(1, std::memory_order_relaxed)) < cfg.total_msgs) {
            try {
                mq::MessageBuilder builder(cfg.msg_size);
                std::uint8_t* dst = builder.data();
                if (cfg.msg_size <= pattern_buf.size()) {
                    std::memcpy(dst, pattern_buf.data(), cfg.msg_size);
                } else {
                    for (std::size_t off = 0; off < cfg.msg_size; off += pattern_buf.size()) {
                        std::size_t n = std::min(pattern_buf.size(), cfg.msg_size - off);
                        std::memcpy(dst + off, pattern_buf.data(), n);
                    }
                }
                std::memcpy(dst, &local_seq, sizeof(local_seq));
                if (!mq.publish(std::move(builder), 5ull * 1000 * 1000 * 1000)) {
                    break;
                }
            } catch (const std::exception& e) {
                std::fprintf(stderr, "producer exception: %s\n", e.what());
                break;
            }
        }
    };

    auto consumer_fn = [&](int tid) {
        auto& my_samples = lat_samples[tid];
        while (!start_flag.load(std::memory_order_acquire)) {}
        std::uint64_t local_cnt = 0;
        mq::MessageView view;
        while (true) {
            if (mq.pop_blocking(view, 10 * 1000 * 1000)) {
                ++local_cnt;
                cons_count.fetch_add(1, std::memory_order_relaxed);
                if ((local_cnt & (SAMPLE_MOD - 1)) == 0) {
                    my_samples.push_back(view.e2e_latency_ns);
                }
            } else {
                if (prod_done.load(std::memory_order_acquire) && mq.empty()) break;
            }
        }
    };

    auto consumer_batch_fn = [&](int tid) {
        auto& my_samples = lat_samples[tid];
        while (!start_flag.load(std::memory_order_acquire)) {}
        std::uint64_t local_cnt = 0;
        std::vector<mq::MessageView> batch;
        batch.reserve(cfg.batch_size);
        while (true) {
            batch.clear();
            const std::size_t got = mq.pop_batch(batch, cfg.batch_size, 10 * 1000 * 1000);
            if (got > 0) {
                local_cnt += got;
                cons_count.fetch_add(got, std::memory_order_relaxed);
                for (std::size_t i = 0; i < got; ++i) {
                    if ((local_cnt & (SAMPLE_MOD - 1)) == (i & (SAMPLE_MOD - 1))) {
                        my_samples.push_back(batch[i].e2e_latency_ns);
                    }
                }
            } else {
                if (prod_done.load(std::memory_order_acquire) && mq.empty()) break;
            }
        }
    };

    std::vector<std::thread> producers, consumers;
    for (int i = 0; i < cfg.producers; ++i) producers.emplace_back(producer_fn, i);
    for (int i = 0; i < cfg.consumers; ++i) {
        if (cfg.batch_mode) consumers.emplace_back(consumer_batch_fn, i);
        else                consumers.emplace_back(consumer_fn, i);
    }

    const auto t_start = steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    for (auto& t : producers) t.join();
    prod_done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();
    const auto t_end = steady_clock::now();

    const double wall_sec = duration<double>(t_end - t_start).count();
    const std::uint64_t actual_msgs = cons_count.load();

    std::vector<std::uint64_t> all_lat;
    all_lat.reserve(samples_expected);
    for (auto& v : lat_samples) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    auto percentile = [&](double p) -> double {
        if (all_lat.empty()) return 0.0;
        const std::size_t idx = std::min(all_lat.size() - 1,
            (std::size_t)(all_lat.size() * p));
        return all_lat[idx] / 1000.0;
    };

    double avg_lat_us = 0;
    if (!all_lat.empty()) {
        std::uint64_t sum = 0;
        for (auto v : all_lat) sum += v;
        avg_lat_us = (sum / 1000.0) / all_lat.size();
    }

    BenchResult result;
    result.name = name;
    result.wall_sec = wall_sec;
    result.total_msgs = actual_msgs;
    result.throughput_qps = (wall_sec > 0) ? (actual_msgs / wall_sec) : 0;
    result.avg_latency_us = avg_lat_us;
    result.p50_latency_us = percentile(0.50);
    result.p99_latency_us = percentile(0.99);
    result.p999_latency_us = percentile(0.999);
    return result;
}

static BenchResult run_latency_bench(const std::string& name, std::size_t msg_size) {
    using namespace std::chrono;
    constexpr std::uint64_t ITERS = 200000;
    mq::MessageQueue mq({4096, "lat_bench"});

    for (int i = 0; i < 1000; ++i) {
        mq::MessageBuilder b(msg_size);
        mq.publish(std::move(b));
        mq::MessageView v;
        mq.pop_try(v);
    }

    std::vector<std::uint64_t> samples;
    samples.reserve(ITERS);

    const auto t0 = steady_clock::now();
    for (std::uint64_t i = 0; i < ITERS; ++i) {
        mq::MessageBuilder b(msg_size);
        mq.publish(std::move(b));
        mq::MessageView v;
        mq.pop_blocking(v, 100ull * 1000 * 1000);
        samples.push_back(v.e2e_latency_ns);
    }
    const auto t1 = steady_clock::now();

    std::sort(samples.begin(), samples.end());
    auto pct = [&](double p) -> double {
        const std::size_t idx = std::min(samples.size() - 1, (std::size_t)(samples.size() * p));
        return samples[idx] / 1000.0;
    };
    std::uint64_t sum = 0;
    for (auto v : samples) sum += v;
    const double wall = duration<double>(t1 - t0).count();

    BenchResult r;
    r.name = name;
    r.wall_sec = wall;
    r.total_msgs = ITERS;
    r.throughput_qps = ITERS / wall;
    r.avg_latency_us = (sum / 1000.0) / samples.size();
    r.p50_latency_us = pct(0.50);
    r.p99_latency_us = pct(0.99);
    r.p999_latency_us = pct(0.999);
    return r;
}

static BenchConfig make_config(int prod, int cons, std::size_t size,
                               std::uint64_t total, bool batch = false,
                               std::size_t bs = 32) {
    BenchConfig c;
    c.producers = prod;
    c.consumers = cons;
    c.msg_size = size;
    c.total_msgs = total;
    c.batch_mode = batch;
    c.batch_size = bs;
    return c;
}

static void print_memory_report() {
    auto& pool = mq::MemoryPool::instance();
    std::printf("\n[MemoryPool Verification]\n");
    std::printf("  %-12s %8s %8s %8s %s\n", "Class", "Size", "InUse", "Free", "Status");
    std::printf("  %-12s %8s %8s %8s %s\n", "-----", "----", "-----", "----", "------");
    bool leak_found = false;
    for (std::size_t i = 0; i < 5; ++i) {
        const std::size_t inuse = pool.slab_alloc_count(i);
        const std::size_t free_cnt = pool.slab_free_count(i);
        const char* status = (inuse == 0) ? "OK" : "LEAK";
        if (inuse > 0) leak_found = true;
        std::printf("  Slab[%zu]     %5zuB   %6zu   %6zu   %s\n",
            i, mq::MemoryPool::SLAB_SIZES[i], inuse, free_cnt, status);
    }
    const std::size_t big = pool.big_block_count();
    const char* big_status = (big == 0) ? "OK" : "LEAK";
    if (big > 0) leak_found = true;
    std::printf("  Big blocks    >16KB   %6zu        0   %s\n", big, big_status);
    std::printf("  Total bytes in use: %zu (%.2f MB)\n",
        pool.total_bytes_used(), pool.total_bytes_used() / 1024.0 / 1024.0);
    std::printf("  Overall: %s\n", leak_found ? "LEAK DETECTED" : "NO LEAKS");
    pool.shutdown();
}

int main(int argc, char** argv) {
    std::uint64_t scale = 1;
    if (argc > 1) scale = std::strtoull(argv[1], nullptr, 10);
    if (scale == 0) scale = 1;

    std::printf("\n");
    std::printf("=======================================================================\n");
    std::printf("  MQ Middleware Performance Benchmark  (C++17, stdlib-only)\n");
    std::printf("=======================================================================\n\n");

#if defined(__x86_64__) || defined(_M_X64)
    std::printf("Arch: x86_64 | ");
#elif defined(__aarch64__) || defined(_M_ARM64)
    std::printf("Arch: aarch64 | ");
#else
    std::printf("Arch: unknown | ");
#endif
    std::printf("CPU threads: %u | Scale: %llux\n\n",
        std::thread::hardware_concurrency(), (unsigned long long)scale);

    std::printf("[Group 1] Message Size Impact - 4P4C, varying payload\n");
    print_header();
    {
        BenchResult r = run_benchmark("4P4C 64B",    make_config(4, 4, 64,    5000000/scale));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("4P4C 256B",   make_config(4, 4, 256,   5000000/scale));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("4P4C 1KB",    make_config(4, 4, 1024,  3000000/scale));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("4P4C 4KB",    make_config(4, 4, 4096,  2000000/scale));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("4P4C 16KB",   make_config(4, 4, 16384, 1000000/scale));
        print_result(r);
    }

    std::printf("\n[Group 2] Thread Scalability - 64B msg, varying P/C count\n");
    print_header();
    {
        BenchResult r = run_benchmark("1P1C 64B",    make_config(1, 1, 64, 3000000/scale));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("2P2C 64B",    make_config(2, 2, 64, 4000000/scale));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("4P4C 64B",    make_config(4, 4, 64, 5000000/scale));
        print_result(r);
    }
    {
        int hw = std::thread::hardware_concurrency();
        if (hw >= 8) {
            BenchResult r = run_benchmark("8P8C 64B", make_config(8, 8, 64, 6000000/scale));
            print_result(r);
        } else {
            std::printf("  (8P8C skipped: only %u HW threads)\n", hw);
        }
    }

    std::printf("\n[Group 3] Batch vs Per-msg - 4P4C 64B\n");
    print_header();
    {
        BenchResult r = run_benchmark("Per-msg",      make_config(4, 4, 64, 5000000/scale, false));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("Batch(32)",    make_config(4, 4, 64, 5000000/scale, true, 32));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("Batch(64)",    make_config(4, 4, 64, 5000000/scale, true, 64));
        print_result(r);
    }
    {
        BenchResult r = run_benchmark("Batch(128)",   make_config(4, 4, 64, 5000000/scale, true, 128));
        print_result(r);
    }

    std::printf("\n[Group 4] E2E Latency (single thread ping-pong)\n");
    print_header();
    {
        BenchResult r = run_latency_bench("Lat 64B",  64);
        print_result(r);
    }
    {
        BenchResult r = run_latency_bench("Lat 256B", 256);
        print_result(r);
    }
    {
        BenchResult r = run_latency_bench("Lat 1KB",  1024);
        print_result(r);
    }
    {
        BenchResult r = run_latency_bench("Lat 4KB",  4096);
        print_result(r);
    }

    print_memory_report();
    std::printf("\nBenchmark complete.\n\n");
    return 0;
}
