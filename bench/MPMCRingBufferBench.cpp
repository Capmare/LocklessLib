// MPMCRingBufferBench.cpp

#include <lockless/MPMCRingBuffer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <thread>
#include <vector>

static bool sanity_check() {
    constexpr size_t CAP = 8;
    Lockless::MPMCRingBuffer<int, CAP> q;

    // Basic push/pop
    if (!q.try_push(42)) { std::printf("FAIL: push 42\n"); return false; }
    if (!q.try_push(43)) { std::printf("FAIL: push 43\n"); return false; }

    auto v1 = q.try_pop();
    if (!v1 || *v1 != 42) { std::printf("FAIL: pop expected 42, got %d\n", v1 ? *v1 : -1); return false; }

    auto v2 = q.try_pop();
    if (!v2 || *v2 != 43) { std::printf("FAIL: pop expected 43, got %d\n", v2 ? *v2 : -1); return false; }

    // Fill to capacity
    for (int i = 0; i < static_cast<int>(CAP); ++i) {
        if (!q.try_push(i)) { std::printf("FAIL: fill push %d\n", i); return false; }
    }
    std::printf("  capacity %zu, filled %zu items\n", CAP, CAP);

    // Drain all
    for (int i = 0; i < static_cast<int>(CAP); ++i) {
        auto v = q.try_pop();
        if (!v || *v != i) { std::printf("FAIL: drain expected %d, got %d\n", i, v ? *v : -1); return false; }
    }

    // Single-threaded push+pop interleaved
    for (int i = 0; i < 100'000; ++i) {
        if (!q.try_push(i)) { std::printf("FAIL: interleaved push %d\n", i); return false; }
        auto v = q.try_pop();
        if (!v || *v != i) { std::printf("FAIL: interleaved pop expected %d\n", i); return false; }
    }

    // Multi-threaded correctness: 2P x 2C, verify all items arrive
    {
        constexpr size_t MCAP = 1 << 10;
        constexpr uint64_t PER_PRODUCER = 50'000;
        constexpr int NUM_PRODUCERS = 2;
        constexpr int NUM_CONSUMERS = 2;
        constexpr uint64_t TOTAL = PER_PRODUCER * NUM_PRODUCERS;

        Lockless::MPMCRingBuffer<uint64_t, MCAP> mq;
        std::atomic<uint64_t> consumed{0};
        std::atomic<bool> go{false};

        std::vector<std::thread> producers;
        for (int p = 0; p < NUM_PRODUCERS; ++p) {
            producers.emplace_back([&, p] {
                while (!go.load(std::memory_order_acquire)) ;
                for (uint64_t i = 0; i < PER_PRODUCER; ++i) {
                    uint64_t val = p * PER_PRODUCER + i;
                    while (!mq.try_push(val)) ;
                }
            });
        }

        std::vector<std::thread> consumers;
        std::vector<std::vector<uint64_t>> results(NUM_CONSUMERS);
        for (int c = 0; c < NUM_CONSUMERS; ++c) {
            consumers.emplace_back([&, c] {
                results[c].reserve(TOTAL);
                while (!go.load(std::memory_order_acquire)) ;
                while (true) {
                    auto item = mq.try_pop();
                    if (item) {
                        results[c].push_back(*item);
                        if (consumed.fetch_add(1, std::memory_order_acq_rel) + 1 >= TOTAL)
                            return;
                    } else if (consumed.load(std::memory_order_acquire) >= TOTAL) {
                        return;
                    }
                }
            });
        }

        go.store(true, std::memory_order_release);
        for (auto& t : producers) t.join();
        for (auto& t : consumers) t.join();

        // Merge and sort results, verify no duplicates or missing values
        std::vector<uint64_t> all;
        for (auto& r : results) all.insert(all.end(), r.begin(), r.end());
        std::sort(all.begin(), all.end());

        if (all.size() != TOTAL) {
            std::printf("FAIL: MT expected %llu items, got %zu\n",
                        static_cast<unsigned long long>(TOTAL), all.size());
            return false;
        }

        for (uint64_t i = 0; i < TOTAL; ++i) {
            if (all[i] != i) {
                std::printf("FAIL: MT missing or duplicate value at index %llu (got %llu)\n",
                            static_cast<unsigned long long>(i),
                            static_cast<unsigned long long>(all[i]));
                return false;
            }
        }
        std::printf("  multi-threaded correctness: 2P x 2C, %llu items OK\n",
                    static_cast<unsigned long long>(TOTAL));
    }

    std::printf("[SANITY CHECK PASSED]\n\n");
    return true;
}

template<typename T, std::size_t Capacity>
class MutexMPMCQueue {
public:
    bool try_push(const T& value) {
        std::lock_guard lock(mtx_);
        if (size_ >= Capacity - 1) return false;
        queue_.push(value);
        ++size_;
        return true;
    }

    std::optional<T> try_pop() {
        std::lock_guard lock(mtx_);
        if (queue_.empty()) return std::nullopt;
        T value = std::move(queue_.front());
        queue_.pop();
        --size_;
        return value;
    }

private:
    std::queue<T> queue_;
    std::mutex mtx_;
    std::size_t size_{0};
};

static constexpr uint64_t    WARMUP_ITERS = 100'000;
static constexpr uint64_t    BENCH_ITERS  = 2'000'000;
static constexpr std::size_t QUEUE_CAP    = 1 << 14;

[[nodiscard]] static inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::steady_clock::now().time_since_epoch().count());
}

static std::vector<uint64_t> latency_ns;

template<typename Queue>
static void run_latency(const char* label, uint64_t total_iters,
                        int num_producers, int num_consumers, Queue& queue) {
    latency_ns.clear();
    std::atomic<bool> start_flag{false};
    std::atomic<uint64_t> consumed{0};

    const uint64_t per_producer = total_iters / num_producers;
    const uint64_t total = per_producer * num_producers;

    std::vector<std::thread> producers;
    producers.reserve(num_producers);
    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&, per_producer] {
            while (!start_flag.load(std::memory_order_acquire)) ;
            for (uint64_t i = 0; i < per_producer; ++i) {
                const uint64_t ts = now_ns();
                while (!queue.try_push(ts)) ;
            }
        });
    }

    std::vector<std::thread> consumers;
    consumers.reserve(num_consumers);
    std::vector<std::vector<uint64_t>> per_thread_latency(num_consumers);

    for (int c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&, c, total] {
            per_thread_latency[c].reserve(total / num_consumers + 1024);
            while (!start_flag.load(std::memory_order_acquire)) ;
            while (true) {
                auto item = queue.try_pop();
                if (item) {
                    per_thread_latency[c].push_back(now_ns() - *item);
                    if (consumed.fetch_add(1, std::memory_order_acq_rel) + 1 >= total)
                        return;
                } else if (consumed.load(std::memory_order_acquire) >= total) {
                    return;
                }
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    start_flag.store(true, std::memory_order_release);

    for (auto& t : producers) t.join();
    for (auto& t : consumers) t.join();

    for (auto& v : per_thread_latency)
        latency_ns.insert(latency_ns.end(), v.begin(), v.end());

    if (latency_ns.empty()) {
        std::printf("[%s] no samples collected\n\n", label);
        return;
    }

    std::sort(latency_ns.begin(), latency_ns.end());

    auto pct = [&](double p) -> uint64_t {
        return latency_ns[static_cast<std::size_t>(p * (latency_ns.size() - 1))];
    };

    const double avg = static_cast<double>(
        std::accumulate(latency_ns.begin(), latency_ns.end(), uint64_t{0}))
        / static_cast<double>(latency_ns.size());

    std::printf("[%s] %llu samples, %dP x %dC\n",
                label,
                static_cast<unsigned long long>(latency_ns.size()),
                num_producers, num_consumers);
    std::printf("  avg    %8.1f ns\n", avg);
    std::printf("  p50    %8llu ns\n", static_cast<unsigned long long>(pct(0.500)));
    std::printf("  p90    %8llu ns\n", static_cast<unsigned long long>(pct(0.900)));
    std::printf("  p99    %8llu ns\n", static_cast<unsigned long long>(pct(0.990)));
    std::printf("  p99.9  %8llu ns\n", static_cast<unsigned long long>(pct(0.999)));
    std::printf("  p99.99 %8llu ns\n", static_cast<unsigned long long>(pct(0.9999)));
    std::printf("  max    %8llu ns\n\n", static_cast<unsigned long long>(latency_ns.back()));
}

template<typename Queue>
static void run_throughput(const char* label, int num_producers, int num_consumers, Queue& queue) {
    std::atomic<bool> go{false};
    constexpr uint64_t TOTAL = 10'000'000;
    const uint64_t per_producer = TOTAL / num_producers;
    const uint64_t total = per_producer * num_producers;
    std::atomic<uint64_t> consumed{0};

    std::vector<std::thread> producers;
    producers.reserve(num_producers);
    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&, per_producer] {
            while (!go.load(std::memory_order_acquire)) ;
            for (uint64_t i = 0; i < per_producer; ++i)
                while (!queue.try_push(i)) ;
        });
    }

    std::vector<std::thread> consumers;
    consumers.reserve(num_consumers);
    for (int c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&, total] {
            while (!go.load(std::memory_order_acquire)) ;
            while (true) {
                if (queue.try_pop()) {
                    if (consumed.fetch_add(1, std::memory_order_acq_rel) + 1 >= total)
                        return;
                } else if (consumed.load(std::memory_order_acquire) >= total) {
                    return;
                }
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);

    for (auto& t : producers) t.join();
    for (auto& t : consumers) t.join();
    auto end = std::chrono::steady_clock::now();

    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    std::printf("[%s] %llu ops, %dP x %dC\n",
                label,
                static_cast<unsigned long long>(total),
                num_producers, num_consumers);
    std::printf("  total  %8ld ms\n", ns / 1'000'000);
    std::printf("  per op %8ld ns\n\n", ns / static_cast<long>(total));
}

struct Config {
    int producers;
    int consumers;
};

int main() {
    std::printf("clock resolution: %ld ns\n",
        static_cast<long>(std::chrono::steady_clock::period::num * 1'000'000'000L
                        / std::chrono::steady_clock::period::den));
    std::printf("queue capacity:   %zu slots\n\n", QUEUE_CAP);

    if (!sanity_check()) {
        std::printf("Sanity check failed, aborting benchmarks.\n");
        return 1;
    }

    constexpr Config configs[] = {
        {1, 1},
        {2, 2},
        {4, 2},
        {4, 4},
        {8, 4},
    };

    // Lock-free
    for (auto [np, nc] : configs) {
        {
            Lockless::MPMCRingBuffer<uint64_t, QUEUE_CAP> warmup_q;
            run_latency("WARMUP", WARMUP_ITERS, np, nc, warmup_q);
        }
        {
            Lockless::MPMCRingBuffer<uint64_t, QUEUE_CAP> q;
            run_latency("LOCK-FREE LATENCY", BENCH_ITERS, np, nc, q);
        }
        {
            Lockless::MPMCRingBuffer<uint64_t, QUEUE_CAP> q;
            run_throughput("LOCK-FREE THROUGHPUT", np, nc, q);
        }
    }

    std::printf("========================================\n\n");

    // Mutex
    for (auto [np, nc] : configs) {
        {
            MutexMPMCQueue<uint64_t, QUEUE_CAP> warmup_q;
            run_latency("WARMUP", WARMUP_ITERS, np, nc, warmup_q);
        }
        {
            MutexMPMCQueue<uint64_t, QUEUE_CAP> q;
            run_latency("MUTEX LATENCY", BENCH_ITERS, np, nc, q);
        }
        {
            MutexMPMCQueue<uint64_t, QUEUE_CAP> q;
            run_throughput("MUTEX THROUGHPUT", np, nc, q);
        }
    }
}