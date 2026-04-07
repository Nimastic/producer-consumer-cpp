// Test file for spsc_ring.hpp
// Build and run:
//   g++ -std=c++20 -O2 -pthread test_spsc.cpp -o test_spsc && ./test_spsc

#include "spsc_ring.hpp"
#include <cassert>
#include <cstdio>
#include <thread>

int main() {

    // ── Test 1: basic push/pop FIFO order ───────────────────────────────
    SPSCRingBuffer<int, 8> ring;

    assert(ring.push(10));
    assert(ring.push(20));
    assert(ring.push(30));

    int v = 0;
    assert(ring.pop(v) && v == 10);
    assert(ring.pop(v) && v == 20);
    assert(ring.pop(v) && v == 30);
    assert(!ring.pop(v));   // empty — must return false
    std::printf("PASS: basic push/pop\n");

    // ── Test 2: full detection ───────────────────────────────────────────
    for (int i = 0; i < 8; i++) ring.push(i);
    assert(!ring.push(99)); // ring is full — must return false
    std::printf("PASS: full detection\n");

    // ── Test 3: wrap-around (drain, then refill) ─────────────────────────
    // cursors keep growing past N — slot index must wrap correctly
    for (int i = 0; i < 8; i++) ring.pop(v);
    for (int i = 0; i < 8; i++) assert(ring.push(i * 10));
    std::printf("PASS: wrap-around\n");

    // ── Test 4: threaded — producer sends 100k ints, consumer checks FIFO
    SPSCRingBuffer<int, 1024> big_ring;
    bool fifo_ok = true;

    std::thread consumer([&] {
        int expected = 0, val = 0;
        while (expected < 100000) {
            if (big_ring.pop(val)) {
                if (val != expected) fifo_ok = false;
                expected++;
            }
        }
    });

    for (int i = 0; i < 100000; i++)
        while (!big_ring.push(i)) {} // spin until space

    consumer.join();
    assert(fifo_ok);
    std::printf("PASS: threaded FIFO (100k ints)\n");

    std::printf("\nAll tests passed!\n");
    return 0;
}
