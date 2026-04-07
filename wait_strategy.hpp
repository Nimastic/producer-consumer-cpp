#pragma once
#include <thread>
#include <chrono>

// What is a wait strategy?
// When pop() returns false (ring empty) or push() returns false (ring full),
// the caller spins in a loop retrying. The wait strategy decides what that
// loop does between retries. It's a dial between "fastest reaction" and
// "least CPU waste".

// ── BusySpinWait ─────────────────────────────────────────────────────────
// Never yields. Loops at full CPU speed. Reaction time: < 1 ns.
//
// Use when: this thread owns a DEDICATED, ISOLATED CPU core.
// Never use: when thread count > core count — threads starve each other.
//
// On a real HFT server, isolcpus=2,3 in the kernel removes those cores
// from the OS scheduler entirely. Only your pinned thread runs there.
struct BusySpinWait {
    void wait() noexcept {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();  // x86: PAUSE instruction
#elif defined(__aarch64__) || defined(__arm__)
        asm volatile("yield" ::: "memory");  // ARM: YIELD instruction (Apple Silicon)
#endif
        // This is a CPU hint meaning "I am spinning, not stalling."
        // Without it: the CPU speculatively runs hundreds of loop iterations
        // ahead, filling its reorder buffer — wasted cycles when we exit.
        // With it: CPU knows not to speculate. Also reduces power draw.
    }
};

// ── YieldWait ─────────────────────────────────────────────────────────────
// Tells the OS: "I have nothing useful to do, give my turn to another thread."
// Reaction time: ~1–50 µs depending on how busy the OS scheduler is.
//
// Use when: running in a dev environment, benchmarks, or shared cores.
// This is the safe default when you don't have isolated cores.
struct YieldWait {
    void wait() noexcept {
        std::this_thread::yield();
        // Calls sched_yield() on Linux.
        // The OS deschedules this thread and runs something else.
        // When it comes back to us, we try pop/push again.
    }
};

// ── SleepWait ─────────────────────────────────────────────────────────────
// Sleeps for 1 microsecond. Fully gives up the CPU.
// Reaction time: ~50–200 µs (OS tick granularity).
//
// Note: sleep_for(1µs) often actually sleeps for 50–200µs because the OS
// timer resolution is coarser than 1µs. The requested time is a minimum.
//
// Use when: background consumers, monitoring, anything non-latency-critical.
// Never use: on the matching engine hot path.
struct SleepWait {
    void wait() noexcept {
        std::this_thread::sleep_for(std::chrono::microseconds(1));
    }
};