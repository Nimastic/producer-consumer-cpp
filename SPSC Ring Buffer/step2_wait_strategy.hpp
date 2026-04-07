#pragma once
// ═══════════════════════════════════════════════════════════════════════════
//  STEP 2 — Wait Strategies
//
//  Goal: understand the CPU cost dial. Every ring buffer that spins must
//  choose what to do during the spin. This choice is the difference between:
//    - Burning a core completely (BusySpinWait) → ~0 ns reaction time
//    - Sharing the core (YieldWait)             → ~1 µs reaction time
//    - Giving the CPU back entirely (SleepWait) → ~50 µs reaction time
//
//  YOUR TASK: implement all three below, then make it a template parameter
//  on your SPSCRingBuffer.
// ═══════════════════════════════════════════════════════════════════════════

#pragma once
#include <thread>
#include <chrono>

namespace learn {

// ── BusySpinWait ──────────────────────────────────────────────────────────
//
// WHY the PAUSE instruction (x86 _mm_pause / __builtin_ia32_pause):
//
//   Without PAUSE, a tight spin loop can saturate the memory bus.
//   The CPU's out-of-order engine speculatively executes MANY iterations of
//   the loop, filling the reorder buffer (ROB) with speculative loads.
//   When the spin finally exits, all those speculative loads must be flushed,
//   causing a ~15 cycle penalty.
//
//   PAUSE tells the CPU: "I am spinning, not stalling. Don't speculate."
//   This:
//     1. Reduces power consumption significantly
//     2. Prevents the ROB flush penalty on exit
//     3. On hyper-threaded CPUs, yields resources to the sibling logical core
//
//   On ARM: the equivalent is the YIELD instruction (asm volatile("yield")).
//   It's a hint, not a yield to the OS scheduler.
//
// !! DANGER: BusySpinWait requires exclusive core ownership !!
//   If two threads both BusySpin on the SAME PHYSICAL CORE, they starve each
//   other. Neither makes progress → effective deadlock.
//   This is why you need `isolcpus=2,3` in the kernel boot params, AND
//   `pthread_setaffinity_np` to pin each thread to its own isolated core.
//
struct BusySpinWait {
    void wait() noexcept {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();  // emit PAUSE instruction on x86
#elif defined(__aarch64__) || defined(__arm__)
        asm volatile("yield" ::: "memory"); // ARM YIELD hint
#else
        // Fallback for unknown architectures: compiler barrier only
        asm volatile("" ::: "memory");
#endif
    }
};

// ── YieldWait ─────────────────────────────────────────────────────────────
//
// std::this_thread::yield():
//   Calls sched_yield() on Linux, which deschedules the current thread
//   and lets the OS scheduler pick another thread to run.
//
//   This is correct if thread count > core count.
//   It's wrong for true HFT hot path because each yield adds ~1-10 µs
//   of OS scheduling latency in the worst case.
//
//   Use this in benchmarks when you don't have isolated cores.
//   Use BusySpinWait when you have dedicated, isolated cores.
//
struct YieldWait {
    void wait() noexcept {
        std::this_thread::yield();
    }
};

// ── SleepWait ─────────────────────────────────────────────────────────────
//
// Appropriate for background or low-priority consumers that don't need
// microsecond reaction times. Completely gives up the CPU.
//
// On Linux, sleep_for(1µs) typically sleeps for 50-200µs due to OS tick
// granularity and wakeup latency. The requested duration is a MINIMUM.
//
template <int MicrosecondSleep = 1>
struct SleepWait {
    void wait() noexcept {
        std::this_thread::sleep_for(std::chrono::microseconds(MicrosecondSleep));
    }
};

// ─────────────────────────────────────────────────────────────────────────
//  YOUR TASK: make WaitStrategy a template parameter on your SPSCRingBuffer
//
//  Change the class definition from:
//    template <typename T, std::size_t N>
//    class SPSCRingBuffer { ... }
//
//  To:
//    template <typename T, std::size_t N, typename WaitStrategy = BusySpinWait>
//    class SPSCRingBuffer {
//        WaitStrategy wait_;
//        ...
//        bool push_blocking(const T& val) {
//            while (!push(val)) wait_.wait();
//            return true;
//        }
//        bool pop_blocking(T& out) {
//            while (!pop(out)) wait_.wait();
//            return true;
//        }
//    };
//
//  The non-blocking push/pop remain unchanged.
//  The blocking variants use the wait strategy.
// ─────────────────────────────────────────────────────────────────────────

} // namespace learn

// ═══════════════════════════════════════════════════════════════════════════
//  INTERVIEW QUESTIONS:
//
//  Q1: Why does BusySpinWait require exclusive core ownership?
//  Q2: What does the PAUSE instruction actually do at the hardware level?
//  Q3: Why does sleep_for(1µs) often sleep for 100µs?
//  Q4: If you're running in a Docker container with 2 vCPUs and you have
//      3 BusySpin threads, what happens?
//      (Answer: effective deadlock — all 3 spin, none makes progress,
//       OS scheduler context-switches between them at random, adding jitter)
//  Q5: Why use YieldWait in the Disruptor benchmark but BusySpinWait in
//      the matching engine hot path?
// ═══════════════════════════════════════════════════════════════════════════
