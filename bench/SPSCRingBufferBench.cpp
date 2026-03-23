//
// Created by capmare on 3/22/26.
//

#ifndef LOCKLESSLIB_RINGBUFFERBENCH_H
#define LOCKLESSLIB_RINGBUFFERBENCH_H

// RingBufferBench.cpp
//
// Latency + throughput benchmark for AtomicRingBuffer vs MutexRingBuffer
//
// Build:
//   cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build
//
// Run:
//   taskset -c 0,2 ./build/ring_buffer_bench

#include <lockless/SPSCRingBuffer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <string_view>
#include <thread>
#include <vector>

using namespace Lockless;

// Mutex-based queue for comparison
template<typename T, std::size_t Capacity>
class MutexRingBuffer {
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

// Generic latency benchmark that works with any queue type
template<typename DataQueue, typename AckQueue>
static void run_latency(const char* label, uint64_t iters,
                        DataQueue& data_queue, AckQueue& ack_queue) {
    latency_ns.clear();
    std::atomic<bool> start_flag{false};

    std::thread prod([&] {
        while (!start_flag.load(std::memory_order_acquire)) ;
        for (uint64_t i = 0; i < iters; ++i) {
            const uint64_t ts = now_ns();
            while (!data_queue.try_push(ts)) ;
            while (!ack_queue.try_pop()) ;
        }
    });

    std::thread cons([&] {
        latency_ns.reserve(iters);
        while (!start_flag.load(std::memory_order_acquire)) ;
        for (uint64_t i = 0; i < iters; ++i) {
            std::optional<uint64_t> item;
            while (!(item = data_queue.try_pop())) ;
            const uint64_t lat = now_ns() - *item;
            latency_ns.push_back(lat);
            while (!ack_queue.try_push(uint8_t{1})) ;
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    start_flag.store(true, std::memory_order_release);
    prod.join();
    cons.join();

    if (std::string_view(label) == "WARMUP") {
        std::printf("[warmup done, %llu iters discarded]\n\n",
                    static_cast<unsigned long long>(iters));
        return;
    }

    std::sort(latency_ns.begin(), latency_ns.end());

    auto pct = [&](double p) -> uint64_t {
        return latency_ns[static_cast<std::size_t>(p * (latency_ns.size() - 1))];
    };

    const double avg = static_cast<double>(
        std::accumulate(latency_ns.begin(), latency_ns.end(), uint64_t{0}))
        / static_cast<double>(latency_ns.size());

    std::printf("[%s] %llu samples\n",
                label, static_cast<unsigned long long>(iters));
    std::printf("  avg    %8.1f ns\n", avg);
    std::printf("  p50    %8llu ns\n", static_cast<unsigned long long>(pct(0.500)));
    std::printf("  p90    %8llu ns\n", static_cast<unsigned long long>(pct(0.900)));
    std::printf("  p99    %8llu ns\n", static_cast<unsigned long long>(pct(0.990)));
    std::printf("  p99.9  %8llu ns\n", static_cast<unsigned long long>(pct(0.999)));
    std::printf("  p99.99 %8llu ns\n", static_cast<unsigned long long>(pct(0.9999)));
    std::printf("  max    %8llu ns\n\n", static_cast<unsigned long long>(latency_ns.back()));
}

// Generic throughput benchmark
template<typename Queue>
static void run_throughput(const char* label, Queue& queue) {
    std::atomic<bool> go{false};
    constexpr uint64_t N = 10'000'000;

    std::thread prod([&] {
        while (!go.load(std::memory_order_acquire)) ;
        for (uint64_t i = 0; i < N; ++i)
            while (!queue.try_push(i)) ;
    });

    std::thread cons([&] {
        while (!go.load(std::memory_order_acquire)) ;
        for (uint64_t i = 0; i < N; ++i)
            while (!queue.try_pop()) ;
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);
    prod.join();
    cons.join();
    auto end = std::chrono::steady_clock::now();

    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    std::printf("[%s] %llu ops\n", label, static_cast<unsigned long long>(N));
    std::printf("  total  %8ld ms\n", ns / 1'000'000);
    std::printf("  per op %8ld ns\n\n", ns / N);
}

int main() {
    std::printf("clock resolution: %ld ns\n",
        static_cast<long>(std::chrono::steady_clock::period::num * 1'000'000'000L
                        / std::chrono::steady_clock::period::den));
    std::printf("queue capacity:   %zu slots\n\n", QUEUE_CAP - 1);

    // Lock-free
    {
        SPSCRingBuffer<uint64_t, QUEUE_CAP> data_q;
        SPSCRingBuffer<uint8_t,  QUEUE_CAP> ack_q;
        run_latency("WARMUP", WARMUP_ITERS, data_q, ack_q);
    }
    {
        SPSCRingBuffer<uint64_t, QUEUE_CAP> data_q;
        SPSCRingBuffer<uint8_t,  QUEUE_CAP> ack_q;
        run_latency("LOCK-FREE LATENCY", BENCH_ITERS, data_q, ack_q);
    }
    {
        SPSCRingBuffer<uint64_t, QUEUE_CAP> tp_q;
        run_throughput("LOCK-FREE THROUGHPUT", tp_q);
    }

    // Mutex
    {
        MutexRingBuffer<uint64_t, QUEUE_CAP> data_q;
        MutexRingBuffer<uint8_t,  QUEUE_CAP> ack_q;
        run_latency("WARMUP", WARMUP_ITERS, data_q, ack_q);
    }
    {
        MutexRingBuffer<uint64_t, QUEUE_CAP> data_q;
        MutexRingBuffer<uint8_t,  QUEUE_CAP> ack_q;
        run_latency("MUTEX LATENCY", BENCH_ITERS, data_q, ack_q);
    }
    {
        MutexRingBuffer<uint64_t, QUEUE_CAP> tp_q;
        run_throughput("MUTEX THROUGHPUT", tp_q);
    }
}

#endif //LOCKLESSLIB_RINGBUFFERBENCH_H
