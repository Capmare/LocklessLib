//
// Created by capmare on 3/22/26.
//
#pragma once

// MPSCRingBufferBench.cpp
//
// Latency + throughput benchmark for MPSCRingBuffer
// Tests with 1, 2, 4, and 8 producers against a single consumer
//
// Build:
//   cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build
//
// Run:
//   taskset -c 0-9 ./build/mpsc_bench

#include <lockless/MPSCRingBuffer.h>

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

// Mutex-based MPSC for comparison
template<typename T, std::size_t Capacity>
class MutexMPSCQueue {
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
static std::mutex latency_mtx;

// Latency benchmark: each producer sends timestamped messages, consumer measures arrival time
template<typename Queue>
static void run_latency(const char* label, uint64_t total_iters, int num_producers, Queue& queue) {
    latency_ns.clear();
    std::atomic<bool> start_flag{false};
    std::atomic<uint64_t> consumed{0};

    const uint64_t iters_per_producer = total_iters / num_producers;

    std::vector<std::thread> producers;
    producers.reserve(num_producers);

    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&, iters_per_producer] {
            while (!start_flag.load(std::memory_order_acquire)) ;
            for (uint64_t i = 0; i < iters_per_producer; ++i) {
                const uint64_t ts = now_ns();
                while (!queue.try_push(ts)) ;
            }
        });
    }

    const uint64_t total = iters_per_producer * num_producers;

    std::thread consumer([&] {
        latency_ns.reserve(total);
        while (!start_flag.load(std::memory_order_acquire)) ;
        for (uint64_t i = 0; i < total; ++i) {
            std::optional<uint64_t> item;
            while (!(item = queue.try_pop())) ;
            latency_ns.push_back(now_ns() - *item);
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    start_flag.store(true, std::memory_order_release);

    for (auto& t : producers) t.join();
    consumer.join();

    std::sort(latency_ns.begin(), latency_ns.end());

    auto pct = [&](double p) -> uint64_t {
        return latency_ns[static_cast<std::size_t>(p * (latency_ns.size() - 1))];
    };

    const double avg = static_cast<double>(
        std::accumulate(latency_ns.begin(), latency_ns.end(), uint64_t{0}))
        / static_cast<double>(latency_ns.size());

    std::printf("[%s] %llu samples, %d producers\n",
                label,
                static_cast<unsigned long long>(total),
                num_producers);
    std::printf("  avg    %8.1f ns\n", avg);
    std::printf("  p50    %8llu ns\n", static_cast<unsigned long long>(pct(0.500)));
    std::printf("  p90    %8llu ns\n", static_cast<unsigned long long>(pct(0.900)));
    std::printf("  p99    %8llu ns\n", static_cast<unsigned long long>(pct(0.990)));
    std::printf("  p99.9  %8llu ns\n", static_cast<unsigned long long>(pct(0.999)));
    std::printf("  p99.99 %8llu ns\n", static_cast<unsigned long long>(pct(0.9999)));
    std::printf("  max    %8llu ns\n\n", static_cast<unsigned long long>(latency_ns.back()));
}

// Throughput benchmark: producers fire as fast as possible, measure total time
template<typename Queue>
static void run_throughput(const char* label, int num_producers, Queue& queue) {
    std::atomic<bool> go{false};
    constexpr uint64_t TOTAL = 10'000'000;
    const uint64_t per_producer = TOTAL / num_producers;

    std::vector<std::thread> producers;
    producers.reserve(num_producers);

    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&, per_producer] {
            while (!go.load(std::memory_order_acquire)) ;
            for (uint64_t i = 0; i < per_producer; ++i)
                while (!queue.try_push(i)) ;
        });
    }

    const uint64_t total = per_producer * num_producers;

    std::thread consumer([&, total] {
        while (!go.load(std::memory_order_acquire)) ;
        for (uint64_t i = 0; i < total; ++i)
            while (!queue.try_pop()) ;
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);

    for (auto& t : producers) t.join();
    consumer.join();
    auto end = std::chrono::steady_clock::now();

    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    std::printf("[%s] %llu ops, %d producers\n",
                label,
                static_cast<unsigned long long>(total),
                num_producers);
    std::printf("  total  %8ld ms\n", ns / 1'000'000);
    std::printf("  per op %8ld ns\n\n", ns / static_cast<long>(total));
}

int main() {
    std::printf("clock resolution: %ld ns\n",
        static_cast<long>(std::chrono::steady_clock::period::num * 1'000'000'000L
                        / std::chrono::steady_clock::period::den));
    std::printf("queue capacity:   %zu slots\n\n", QUEUE_CAP - 1);

    constexpr int producer_counts[] = {1, 2, 4, 8};

    // Lock-free benchmarks
    for (int np : producer_counts) {
        {
            Lockless::MPSCRingBuffer<uint64_t, QUEUE_CAP> warmup_q;
            run_latency("WARMUP", WARMUP_ITERS, np, warmup_q);
        }
        {
            Lockless::MPSCRingBuffer<uint64_t, QUEUE_CAP> q;
            run_latency("LOCK-FREE LATENCY", BENCH_ITERS, np, q);
        }
        {
            Lockless::MPSCRingBuffer<uint64_t, QUEUE_CAP> q;
            run_throughput("LOCK-FREE THROUGHPUT", np, q);
        }
    }

    std::printf("========================================\n\n");

    // Mutex benchmarks
    for (int np : producer_counts) {
        {
            MutexMPSCQueue<uint64_t, QUEUE_CAP> warmup_q;
            run_latency("WARMUP", WARMUP_ITERS, np, warmup_q);
        }
        {
            MutexMPSCQueue<uint64_t, QUEUE_CAP> q;
            run_latency("MUTEX LATENCY", BENCH_ITERS, np, q);
        }
        {
            MutexMPSCQueue<uint64_t, QUEUE_CAP> q;
            run_throughput("MUTEX THROUGHPUT", np, q);
        }
    }
}