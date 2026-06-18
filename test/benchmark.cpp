/**
 * @file benchmark.cpp
 * @brief 百万级QPS性能压测工具
 *
 * 压测场景：
 *   Scene 1: 多生产者 + 多消费者，64B小消息（模拟交易/日志）
 *   Scene 2: 多生产者 + 多消费者，1KB中等消息（模拟业务包）
 *   Scene 3: 多生产者 + 多消费者，批量消费模式对比
 *   Scene 4: 单生产单消费端到端延迟微基准
 *
 * 输出指标：
 *   - Throughput (QPS): 每秒完成的 publish+consume 配对数
 *   - Avg Latency (us): 端到端平均延迟（publish → consume 间隔）
 *   - P50 / P99 / P999 Latency (us): 分位延迟
 *   - CPU时间墙钟时间比（衡量并发度）
 */

#include "mq/message_queue.h"
#include <atomic>
#include <thread>
#include <vector>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <algorithm>
#include <cmath>
#include <random>
#include <sstream>
#include <string>
#include <iomanip>

struct BenchConfig {
    int producers = 4;
    int consumers = 4;
    std::size_t msg_size = 64;
    std::size_t capacity = 1 << 17; // 131072
    std::uint64_t total_msgs = 5 * 1000 * 1000; // 500万条
    bool batch_mode = false;
    std::size_t batch_size = 32;
};

struct BenchResult {
    std::string name;
    double wall_sec;
    double throughput_qps;
    double avg_latency_us;
    double p50_latency_us;
    double p99_latency_us;
    double p999_latency_us;
    std::uint64_t total_msgs;
};

static void print_sep() {
    std::printf("-------------------------------------------------------------------------"
                "----------------\n");
}

static void print_header() {
    print_sep();
    std::printf("%-22s %10s %12s %12s %10s %10s %10s\n",
        "Scene", "Msgs", "QPS", "Avg(us)", "P50(us)", "P99(us)", "P999(us)");
    print_sep();
}

static void print_result(const BenchResult& r) {
    std::printf("%-22s %10llu %12.0f %12.2f %10.2f %10.2f %10.2f\n",
        r.name.c_str(),
        (unsigned long long)r.total_msgs,
        r.throughput_qps,
        r.avg_latency_us,
        r.p50_latency_us,
        r.p99_latency_us,
        r.p999_latency_us);
    print_sep();
}

// ============ 核心压测函数 ============
static BenchResult run_benchmark(const std::string& name, const BenchConfig& cfg) {
    using namespace std::chrono;
    mq::MessageQueue mq({cfg.capacity, "bench_" + name});

    // 填充随机数（避免内存页写时复制干扰）
    std::vector<std::uint8_t> pattern_buf(cfg.msg_size);
    std::mt19937 rng(12345);
    for (auto& b : pattern_buf) b = (std::uint8_t)(rng() & 0xFF);

    std::atomic<std::uint64_t> prod_seq{0};
    std::atomic<std::uint64_t> cons_count{0};
    std::atomic<bool> start_flag{false};

    // 延迟采样（每个消费者记录一部分，避免全量记录开销）
    constexpr std::size_t SAMPLE_MOD = 64; // 每64条采1条
    const std::size_t samples_expected =
        (cfg.total_msgs / SAMPLE_MOD) + cfg.consumers * 100;
    std::vector<std::vector<std::uint64_t>> lat_samples(cfg.consumers);
    for (auto& v : lat_samples) v.reserve(samples_expected / cfg.consumers + 1024);

    // ============ 生产者 ============
    auto producer_fn = [&](int tid) {
        (void)tid;
        while (!start_flag.load(std::memory_order_acquire)) {
            // 自旋等待起跑
        }
        std::uint64_t local_seq;
        while ((local_seq = prod_seq.fetch_add(1, std::memory_order_relaxed)) < cfg.total_msgs) {
            // 零拷贝路径
            try {
                mq::MessageBuilder builder(cfg.msg_size);
                std::uint8_t* dst = builder.data();
                // 简单memcpy模拟业务写载荷（也用零拷贝，dst即最终内存）
                if (cfg.msg_size <= pattern_buf.size()) {
                    std::memcpy(dst, pattern_buf.data(), cfg.msg_size);
                } else {
                    // 大包：用pattern重复填充
                    for (std::size_t off = 0; off < cfg.msg_size; off += pattern_buf.size()) {
                        std::size_t n = std::min(pattern_buf.size(), cfg.msg_size - off);
                        std::memcpy(dst + off, pattern_buf.data(), n);
                    }
                }
                // 写入头部序号（完整性校验用）
                std::memcpy(dst, &local_seq, sizeof(local_seq));
                while (!mq.publish(std::move(builder), 5ull * 1000 * 1000 * 1000)) {
                    // 队列满了重试（5s超时）
                    mq::MessageBuilder b2(cfg.msg_size);
                    std::memcpy(b2.data(), dst, cfg.msg_size);
                    builder = std::move(b2);
                }
            } catch (const std::exception& e) {
                std::fprintf(stderr, "producer exception: %s\n", e.what());
                break;
            }
        }
    };

    // ============ 消费者（非批量） ============
    auto consumer_fn = [&](int tid) {
        auto& my_samples = lat_samples[tid];
        while (!start_flag.load(std::memory_order_acquire)) {}
        std::uint64_t local_cnt = 0;
        mq::MessageView view;
        while (cons_count.load(std::memory_order_acquire) < cfg.total_msgs) {
            if (mq.pop_blocking(view, 10 * 1000 * 1000)) { // 10ms超时
                ++local_cnt;
                cons_count.fetch_add(1, std::memory_order_relaxed);
                // 采样延迟
                if ((local_cnt & (SAMPLE_MOD - 1)) == 0) {
                    my_samples.push_back(view.e2e_latency_ns);
                }
            }
        }
    };

    // ============ 消费者（批量） ============
    auto consumer_batch_fn = [&](int tid) {
        auto& my_samples = lat_samples[tid];
        while (!start_flag.load(std::memory_order_acquire)) {}
        std::uint64_t local_cnt = 0;
        std::vector<mq::MessageView> batch;
        batch.reserve(cfg.batch_size);
        while (cons_count.load(std::memory_order_acquire) < cfg.total_msgs) {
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
            }
        }
    };

    // 启动线程
    std::vector<std::thread> producers, consumers;
    for (int i = 0; i < cfg.producers; ++i) producers.emplace_back(producer_fn, i);
    for (int i = 0; i < cfg.consumers; ++i) {
        if (cfg.batch_mode) consumers.emplace_back(consumer_batch_fn, i);
        else                consumers.emplace_back(consumer_fn, i);
    }

    // 起跑 + 计时
    const auto t_start = steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    // 等生产完
    for (auto& t : producers) t.join();
    // 等消费完
    for (auto& t : consumers) t.join();
    const auto t_end = steady_clock::now();

    const double wall_sec = duration<double>(t_end - t_start).count();
    const std::uint64_t actual_msgs = std::min(cfg.total_msgs, cons_count.load());

    // 收集延迟样本并计算分位
    std::vector<std::uint64_t> all_lat;
    all_lat.reserve(samples_expected);
    for (auto& v : lat_samples) all_lat.insert(all_lat.end(), v.begin(), v.end());
    std::sort(all_lat.begin(), all_lat.end());

    auto percentile = [&](double p) -> double {
        if (all_lat.empty()) return 0.0;
        const std::size_t idx = std::min(all_lat.size() - 1,
            (std::size_t)(all_lat.size() * p));
        return all_lat[idx] / 1000.0; // ns -> us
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

// ============ 端到端延迟微基准（单线程乒乓） ============
static BenchResult run_latency_bench(const std::string& name, std::size_t msg_size) {
    using namespace std::chrono;
    constexpr std::uint64_t ITERS = 200000; // 20万次
    mq::MessageQueue mq({4096, "lat_bench"});

    // warmup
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

// ============ 场景配置 ============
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

int main(int argc, char** argv) {
    std::printf("\n");
    std::printf("╔══════════════════════════════════════════════════════════════════════╗\n");
    std::printf("║       MQ Middleware Performance Benchmark  (C++17, stdlib-only)     ║\n");
    std::printf("╚══════════════════════════════════════════════════════════════════════╝\n\n");

    // 允许命令行调低消息数（快速验证编译通过）
    std::uint64_t scale = 1;
    if (argc > 1) scale = std::strtoull(argv[1], nullptr, 10);
    if (scale == 0) scale = 1;

    // 架构信息
#if defined(__x86_64__) || defined(_M_X64)
    std::printf("Arch: x86_64 | ");
#elif defined(__aarch64__) || defined(_M_ARM64)
    std::printf("Arch: aarch64 | ");
#else
    std::printf("Arch: unknown | ");
#endif
    std::printf("CPU threads: %u | Scale: %llux\n\n",
        std::thread::hardware_concurrency(),
        (unsigned long long)scale);

    // ==================================================
    // 第一组：吞吐基准 - 4P+4C，不同消息大小
    // ==================================================
    std::printf("[Group 1] Throughput Benchmark - 4 producers + 4 consumers\n");
    print_header();
    {
        BenchResult r1 = run_benchmark("4P4C 64B",      make_config(4, 4, 64,      5000000/scale));
        print_result(r1);
        BenchResult r2 = run_benchmark("4P4C 256B",     make_config(4, 4, 256,     5000000/scale));
        print_result(r2);
        BenchResult r3 = run_benchmark("4P4C 1KB",      make_config(4, 4, 1024,    3000000/scale));
        print_result(r3);
        BenchResult r4 = run_benchmark("4P4C 4KB",      make_config(4, 4, 4096,    2000000/scale));
        print_result(r4);
    }

    // ==================================================
    // 第二组：并发扩展 - 固定总消息，扩展生产消费者数
    // ==================================================
    std::printf("\n[Group 2] Scalability Benchmark - 64B msg, varying threads\n");
    print_header();
    {
        BenchResult r1 = run_benchmark("1P1C 64B",      make_config(1, 1, 64, 3000000/scale));
        print_result(r1);
        BenchResult r2 = run_benchmark("2P2C 64B",      make_config(2, 2, 64, 4000000/scale));
        print_result(r2);
        BenchResult r3 = run_benchmark("4P4C 64B",      make_config(4, 4, 64, 5000000/scale));
        print_result(r3);
#if !defined(NDEBUG) || 1
        int hw = std::thread::hardware_concurrency();
        if (hw >= 16) {
            BenchResult r4 = run_benchmark("8P8C 64B",  make_config(8, 8, 64, 6000000/scale));
            print_result(r4);
        }
#endif
    }

    // ==================================================
    // 第三组：批量消费模式对比
    // ==================================================
    std::printf("\n[Group 3] Batch Mode - 4P4C 64B, batch size=32 vs per-msg\n");
    print_header();
    {
        BenchResult r1 = run_benchmark("Per-msg mode", make_config(4, 4, 64, 5000000/scale, false));
        print_result(r1);
        BenchResult r2 = run_benchmark("Batch(32) mode", make_config(4, 4, 64, 5000000/scale, true, 32));
        print_result(r2);
        BenchResult r3 = run_benchmark("Batch(128) mode", make_config(4, 4, 64, 5000000/scale, true, 128));
        print_result(r3);
    }

    // ==================================================
    // 第四组：端到端延迟微基准（单线程乒乓）
    // ==================================================
    std::printf("\n[Group 4] E2E Latency Microbenchmark (single thread ping-pong)\n");
    print_header();
    {
        BenchResult r1 = run_latency_bench("Latency 64B", 64);
        print_result(r1);
        BenchResult r2 = run_latency_bench("Latency 1KB", 1024);
        print_result(r2);
    }

    // ==================================================
    // 总结
    // ==================================================
    std::printf("\n[MemoryPool Stats on Exit]\n");
    auto& pool = mq::MemoryPool::instance();
    for (std::size_t i = 0; i < 5; ++i) {
        std::printf("  Slab cls%zu (%5zuB): inuse=%zu, free=%zu\n",
            i, mq::MemoryPool::SLAB_SIZES[i],
            pool.slab_alloc_count(i), pool.slab_free_count(i));
    }
    std::printf("  Big blocks: %zu, Total bytes: %zu (%.2f MB)\n",
        pool.big_block_count(),
        pool.total_bytes_used(),
        pool.total_bytes_used() / 1024.0 / 1024.0);

    mq::MemoryPool::instance().shutdown();
    std::printf("\nBenchmark complete.\n\n");
    return 0;
}
