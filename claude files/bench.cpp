#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>
#include <numeric>
#include <cstring>

#include "../include/spsc_ring.hpp"
#include "../include/disruptor.hpp"

// ─────────────────────────────────────────────────────────────────────────────
//  Benchmark helpers
// ─────────────────────────────────────────────────────────────────────────────

using Clock = std::chrono::steady_clock;

inline double ns_per_op(Clock::time_point start, Clock::time_point end,
                         uint64_t ops) {
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    return static_cast<double>(ns) / static_cast<double>(ops);
}

inline double million_per_sec(Clock::time_point start, Clock::time_point end,
                               uint64_t ops) {
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    return static_cast<double>(ops) / static_cast<double>(ns) * 1000.0;
}

// ─────────────────────────────────────────────────────────────────────────────
//  1. SPSC Throughput
//     One producer thread, one consumer thread.
//     Measures raw round-trip throughput.
// ─────────────────────────────────────────────────────────────────────────────

void bench_spsc(uint64_t N_OPS) {
    constexpr std::size_t RING_SIZE = 1 << 12; // 4096 slots
    lmax::SPSCRingBuffer<uint64_t, RING_SIZE> ring;

    std::atomic<bool>    ready{false};
    Clock::time_point    t_start, t_end;

    // Consumer thread
    std::thread consumer([&]{
        while (!ready.load(std::memory_order_acquire)) {}
        uint64_t received = 0;
        uint64_t val = 0;
        while (received < N_OPS) {
            if (ring.pop(val))
                ++received;
        }
        t_end = Clock::now();
    });

    // Producer thread
    std::thread producer([&]{
        t_start = Clock::now();
        ready.store(true, std::memory_order_release);
        for (uint64_t i = 0; i < N_OPS; ++i) {
            while (!ring.push(i)) {} // spin until space
        }
    });

    producer.join();
    consumer.join();

    std::printf("  SPSC Ring Buffer:  %8.2f M ops/sec   %6.2f ns/op\n",
                million_per_sec(t_start, t_end, N_OPS),
                ns_per_op(t_start, t_end, N_OPS));
}

// ─────────────────────────────────────────────────────────────────────────────
//  2. Disruptor MPMC Throughput
//     Configurable number of producers and consumers.
// ─────────────────────────────────────────────────────────────────────────────

template <std::size_t NUM_PRODUCERS, std::size_t NUM_CONSUMERS>
void bench_disruptor(uint64_t N_OPS) {
    constexpr std::size_t RING_SIZE = 1 << 12;
    // YieldWait avoids starvation when thread count > CPU cores
    lmax::Disruptor<uint64_t, RING_SIZE, lmax::YieldWait> ring;

    using RingT = lmax::Disruptor<uint64_t, RING_SIZE, lmax::YieldWait>;
    // Register consumers before starting any threads
    std::vector<typename RingT::Consumer> consumers;
    consumers.reserve(NUM_CONSUMERS);
    for (std::size_t i = 0; i < NUM_CONSUMERS; ++i)
        consumers.push_back(ring.add_consumer());

    std::atomic<bool>    ready{false};
    Clock::time_point    t_start, t_end;

    // Each consumer reads all N_OPS events
    std::vector<std::thread> cons_threads;
    std::atomic<int> done_consumers{0};

    for (std::size_t c = 0; c < NUM_CONSUMERS; ++c) {
        cons_threads.emplace_back([&, c]{
            while (!ready.load(std::memory_order_acquire)) {}
            uint64_t received = 0;
            uint64_t val = 0;
            while (received < N_OPS) {
                if (consumers[c].pop(val))
                    ++received;
            }
            if (done_consumers.fetch_add(1) + 1 == (int)NUM_CONSUMERS)
                t_end = Clock::now();
        });
    }

    // Each producer sends N_OPS / NUM_PRODUCERS events
    std::vector<std::thread> prod_threads;
    uint64_t ops_per_producer = N_OPS / NUM_PRODUCERS;

    for (std::size_t p = 0; p < NUM_PRODUCERS; ++p) {
        prod_threads.emplace_back([&, p]{
            if (p == 0) {
                t_start = Clock::now();
                ready.store(true, std::memory_order_release);
            } else {
                while (!ready.load(std::memory_order_acquire)) {}
            }
            for (uint64_t i = 0; i < ops_per_producer; ++i) {
                ring.publish(i);
            }
        });
    }

    for (auto& t : prod_threads) t.join();
    for (auto& t : cons_threads) t.join();

    std::printf("  Disruptor %zuP×%zuC:   %8.2f M ops/sec   %6.2f ns/op\n",
                NUM_PRODUCERS, NUM_CONSUMERS,
                million_per_sec(t_start, t_end, N_OPS),
                ns_per_op(t_start, t_end, N_OPS));
}

// ─────────────────────────────────────────────────────────────────────────────
//  3. Latency measurement (SPSC ping-pong)
//     Measures round-trip latency: producer sends, consumer receives and
//     echoes back, producer measures the round trip.
// ─────────────────────────────────────────────────────────────────────────────

void bench_latency(uint64_t N_OPS) {
    constexpr std::size_t RING_SIZE = 1 << 8;
    lmax::SPSCRingBuffer<uint64_t, RING_SIZE> a_to_b, b_to_a;

    std::vector<double> latencies;
    latencies.reserve(N_OPS);

    std::thread consumer([&]{
        uint64_t val = 0;
        for (uint64_t i = 0; i < N_OPS; ++i) {
            while (!a_to_b.pop(val)) {}
            while (!b_to_a.push(val)) {}
        }
    });

    uint64_t val = 0;
    for (uint64_t i = 0; i < N_OPS; ++i) {
        auto t0 = Clock::now();
        while (!a_to_b.push(i)) {}
        while (!b_to_a.pop(val)) {}
        auto t1 = Clock::now();
        latencies.push_back(
            static_cast<double>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count()));
    }
    consumer.join();

    std::sort(latencies.begin(), latencies.end());
    double p50 = latencies[N_OPS * 50 / 100];
    double p99 = latencies[N_OPS * 99 / 100];
    double p999 = latencies[N_OPS * 999 / 1000];
    double mean = std::accumulate(latencies.begin(), latencies.end(), 0.0) / N_OPS;

    std::printf("\n  SPSC Ping-Pong Latency (N=%lu):\n", N_OPS);
    std::printf("    mean  = %.1f ns\n", mean);
    std::printf("    p50   = %.1f ns\n", p50);
    std::printf("    p99   = %.1f ns\n", p99);
    std::printf("    p99.9 = %.1f ns\n", p999);
}

// ─────────────────────────────────────────────────────────────────────────────
//  main
// ─────────────────────────────────────────────────────────────────────────────

int main() {
    const uint64_t N = 2'000'000;

    std::printf("══════════════════════════════════════════════════\n");
    std::printf("  Ring Buffer Benchmark  (N = %lu ops)\n", N);
    std::printf("══════════════════════════════════════════════════\n\n");

    std::printf("── Throughput ────────────────────────────────────\n");
    bench_spsc(N);
    bench_disruptor<1, 1>(N);
    bench_disruptor<2, 1>(N / 2); // 2P+1C = 3 threads; reduce N to keep time sane
    bench_disruptor<1, 2>(N / 2); // 1P+2C = 3 threads

    bench_latency(100'000);

    std::printf("\n══════════════════════════════════════════════════\n");
    return 0;
}
