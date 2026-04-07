// ═══════════════════════════════════════════════════════════════════════════
//  STEP 1 TEST — Verifies your SPSCRingBuffer implementation
//
//  Build: g++ -std=c++20 -O2 -pthread step1_test.cpp -o step1_test && ./step1_test
//
//  Tests:
//    1. Single-threaded push/pop FIFO order
//    2. Wrap-around: fill → drain → refill × 3
//    3. Full/empty detection
//    4. Threaded: 1M sequential integers, verify no drops, FIFO order
//    5. Threaded latency: steady_clock round-trip per message (p50/p99/p99.9)
// ═══════════════════════════════════════════════════════════════════════════

// Swap this include to test your scratch version vs the annotated reference:
// #include "step1_spsc_ring.hpp"  ← YOUR implementation (namespace scratch)
#include "step1_annotated.hpp"      // ← reference implementation (namespace learn)

#include <cassert>
#include <chrono>
#include <cstdio>
#include <numeric>
#include <thread>
#include <vector>
#include <algorithm>

// Use whichever namespace you're testing
// using namespace scratch;
using namespace learn;

using Clock = std::chrono::steady_clock;

// ── COLOUR HELPERS ──────────────────────────────────────────────────────────
static constexpr const char* GREEN  = "\033[1;32m";
static constexpr const char* RED    = "\033[1;31m";
static constexpr const char* YELLOW = "\033[1;33m";
static constexpr const char* RESET  = "\033[0m";

static int pass_count = 0;
static int fail_count = 0;

void check(bool condition, const char* test_name) {
    if (condition) {
        std::printf("%s✓ PASS%s  %s\n", GREEN, RESET, test_name);
        ++pass_count;
    } else {
        std::printf("%s✗ FAIL%s  %s\n", RED, RESET, test_name);
        ++fail_count;
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  TEST 1 — Single-threaded FIFO
// ═══════════════════════════════════════════════════════════════════════════

void test_single_thread_fifo() {
    std::printf("\n%s── Test 1: Single-threaded FIFO%s\n", YELLOW, RESET);

    SPSCRingBuffer<int, 8> ring;

    // Empty on construction
    check(ring.empty(),         "empty on construction");
    check(ring.size() == 0,     "size == 0 on construction");

    // Push 4 items
    check(ring.push(10),        "push(10) returns true");
    check(ring.push(20),        "push(20) returns true");
    check(ring.push(30),        "push(30) returns true");
    check(ring.push(40),        "push(40) returns true");
    check(ring.size() == 4,     "size == 4 after 4 pushes");
    check(!ring.empty(),        "not empty after push");

    // Pop in FIFO order
    int v = 0;
    ring.pop(v); check(v == 10, "pop → 10 (FIFO order)");
    ring.pop(v); check(v == 20, "pop → 20");
    ring.pop(v); check(v == 30, "pop → 30");
    ring.pop(v); check(v == 40, "pop → 40");
    check(ring.empty(),         "empty after draining");

    // Pop on empty returns false
    check(!ring.pop(v),         "pop on empty returns false");
}

// ═══════════════════════════════════════════════════════════════════════════
//  TEST 2 — Wrap-around: fill/drain 3 times
// ═══════════════════════════════════════════════════════════════════════════

void test_wraparound() {
    std::printf("\n%s── Test 2: Wrap-around (fill→drain × 3)%s\n", YELLOW, RESET);

    SPSCRingBuffer<uint64_t, 4> ring; // capacity = 4
    int v = 0;

    for (int round = 0; round < 3; ++round) {
        // Fill to capacity
        for (int i = 0; i < 4; ++i)
            check(ring.push(i + round * 100), "push returns true");

        // One more push should fail (full)
        check(!ring.push(999), "push on full returns false");
        check(ring.full(),     "ring reports full");

        // Drain completely
        for (int i = 0; i < 4; ++i) {
            uint64_t val = 0;
            ring.pop(val);
            check(val == static_cast<uint64_t>(i + round * 100),
                  "pop returns correct value");
        }

        check(ring.empty(), "ring empty after drain");
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  TEST 3 — Threaded correctness: 1 million sequential integers
// ═══════════════════════════════════════════════════════════════════════════

void test_threaded_fifo() {
    std::printf("\n%s── Test 3: Threaded FIFO (1M integers)%s\n", YELLOW, RESET);

    constexpr uint64_t N_OPS = 1'000'000;
    SPSCRingBuffer<uint64_t, 1 << 12> ring; // 4096-slot ring

    bool   fifo_ok  = true;
    bool   drop_ok  = true;
    uint64_t received = 0;

    // Consumer thread: verify FIFO order
    std::thread consumer([&] {
        uint64_t expected = 0;
        uint64_t val = 0;
        while (expected < N_OPS) {
            if (!ring.pop(val)) continue;
            if (val != expected) { fifo_ok = false; }
            ++expected;
            ++received;
        }
    });

    // Producer thread: send 0, 1, 2, ..., N_OPS-1
    std::thread producer([&] {
        for (uint64_t i = 0; i < N_OPS; ++i)
            while (!ring.push(i)) {} // spin until space
    });

    producer.join();
    consumer.join();

    check(received == N_OPS, "all 1M integers received (no drops)");
    check(fifo_ok,           "FIFO order preserved across all 1M integers");
}

// ═══════════════════════════════════════════════════════════════════════════
//  TEST 4 — Latency measurement with std::chrono::steady_clock
//
//  This implements a PING-PONG benchmark:
//    Producer sends a value → Consumer receives it and echoes back →
//    Producer measures round-trip time.
//
//  WHY steady_clock:
//    - system_clock can jump backwards (NTP adjustments)
//    - steady_clock is monotonically increasing, guaranteed
//    - For latency measurement you ALWAYS use steady_clock
//
//  The round-trip time ÷ 2 ≈ one-way ring buffer latency.
//  On a real HFT server with pinned, isolated cores: ~20-50 ns one-way.
//  On a shared-core laptop/VM: ~200-2000 ns (OS scheduler jitter).
// ═══════════════════════════════════════════════════════════════════════════

void test_latency() {
    std::printf("\n%s── Test 4: Steady-clock ping-pong latency%s\n", YELLOW, RESET);

    constexpr uint64_t N_OPS = 100'000;
    constexpr std::size_t RING_SIZE = 1 << 8; // 256 slots (small = cache-hot)
    SPSCRingBuffer<uint64_t, RING_SIZE> a_to_b, b_to_a;

    // Consumer thread: receive ping, send pong
    std::thread consumer([&] {
        uint64_t val = 0;
        for (uint64_t i = 0; i < N_OPS; ++i) {
            while (!a_to_b.pop(val)) {}  // wait for ping
            while (!b_to_a.push(val)) {} // send pong
        }
    });

    // Producer thread: send ping, wait for pong, measure round-trip
    std::vector<double> latencies_ns;
    latencies_ns.reserve(N_OPS);

    uint64_t pong = 0;
    for (uint64_t i = 0; i < N_OPS; ++i) {
        auto t0 = Clock::now();                   // timestamp BEFORE push
        while (!a_to_b.push(i)) {}               // send ping
        while (!b_to_a.pop(pong)) {}             // wait for pong
        auto t1 = Clock::now();                   // timestamp AFTER echo returned

        // Duration in nanoseconds (double for easier percentile math)
        latencies_ns.push_back(
            static_cast<double>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count()));
    }

    consumer.join();

    // ── Compute percentiles ────────────────────────────────────────────
    std::sort(latencies_ns.begin(), latencies_ns.end());

    double mean  = std::accumulate(latencies_ns.begin(), latencies_ns.end(), 0.0) / N_OPS;
    double p50   = latencies_ns[N_OPS * 50  / 100];
    double p99   = latencies_ns[N_OPS * 99  / 100];
    double p999  = latencies_ns[N_OPS * 999 / 1000];
    double p9999 = latencies_ns[N_OPS - 1]; // worst case

    // ── Print results ─────────────────────────────────────────────────
    std::printf("  Round-trip latency (N=%lu):\n", N_OPS);
    std::printf("    mean   = %7.1f ns\n", mean);
    std::printf("    p50    = %7.1f ns\n", p50);
    std::printf("    p99    = %7.1f ns   ← watch this\n", p99);
    std::printf("    p99.9  = %7.1f ns   ← tail latency matters in HFT\n", p999);
    std::printf("    worst  = %7.1f ns\n", p9999);
    std::printf("\n");

    // ── Annotated interpretation ──────────────────────────────────────
    std::printf("  Interpretation:\n");
    std::printf("    - Round-trip ÷ 2 ≈ one-way latency\n");
    std::printf("    - On pinned, isolated cores (isolcpus): p50 ~ 20-50 ns\n");
    std::printf("    - On shared laptop/VM: p50 ~ 200-2000 ns (OS jitter)\n");
    std::printf("    - p99.9 >> p50 means OS preempted your thread occasionally\n");
    std::printf("    - Pin threads + isolcpus to collapse the tail\n");

    // The test passes if we collected the right number of samples
    check(latencies_ns.size() == N_OPS, "collected all latency samples");
    check(p50 > 0, "p50 latency is positive (sanity check)");
}

// ═══════════════════════════════════════════════════════════════════════════
//  TEST 5 — Throughput measurement (M ops/sec)
// ═══════════════════════════════════════════════════════════════════════════

void test_throughput() {
    std::printf("\n%s── Test 5: Throughput (M ops/sec)%s\n", YELLOW, RESET);

    constexpr uint64_t N_OPS = 2'000'000;
    SPSCRingBuffer<uint64_t, 1 << 12> ring;

    std::atomic<bool> ready{false};
    Clock::time_point t_start, t_end;

    std::thread consumer([&] {
        while (!ready.load(std::memory_order_acquire)) {} // sync start
        uint64_t received = 0, val = 0;
        while (received < N_OPS) {
            if (ring.pop(val)) ++received;
        }
        t_end = Clock::now(); // stop clock when last item consumed
    });

    std::thread producer([&] {
        t_start = Clock::now();             // start clock
        ready.store(true, std::memory_order_release); // release consumer
        for (uint64_t i = 0; i < N_OPS; ++i)
            while (!ring.push(i)) {}
    });

    producer.join();
    consumer.join();

    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t_end - t_start).count();
    double mops = static_cast<double>(N_OPS) / static_cast<double>(ns) * 1000.0;
    double ns_op = static_cast<double>(ns) / static_cast<double>(N_OPS);

    std::printf("  SPSC throughput: %.2f M ops/sec   (%.1f ns/op)\n", mops, ns_op);
    std::printf("  Expected on laptop: 50-300 M ops/sec\n");
    std::printf("  Expected pinned HFT server: 200-800 M ops/sec\n");

    check(mops > 1.0, "throughput > 1 M ops/sec (sanity)");
}

// ═══════════════════════════════════════════════════════════════════════════
//  MAIN
// ═══════════════════════════════════════════════════════════════════════════

int main() {
    std::printf("╔══════════════════════════════════════════════════╗\n");
    std::printf("║   STEP 1: SPSC Ring Buffer Tests                  ║\n");
    std::printf("╚══════════════════════════════════════════════════╝\n");

    test_single_thread_fifo();
    test_wraparound();
    test_threaded_fifo();
    test_latency();
    test_throughput();

    std::printf("\n══════════════════════════════════════════════════\n");
    std::printf("  Results: %s%d passed%s, %s%d failed%s\n",
                GREEN, pass_count, RESET,
                fail_count > 0 ? RED : GREEN, fail_count, RESET);
    std::printf("══════════════════════════════════════════════════\n\n");

    if (fail_count > 0) {
        std::printf("NEXT: re-read step1_annotated.hpp and compare your\n");
        std::printf("      implementation with the annotated reference.\n");
    } else {
        std::printf("NEXT: read step2_wait_strategy.hpp and step2_annotated.hpp\n");
        std::printf("      then move to step3_disruptor.hpp (MPSC extension)\n");
    }

    return fail_count > 0 ? 1 : 0;
}
