#pragma once
#include <thread>
#include <chrono>

// ─────────────────────────────────────────────────────────────────────────────
//  Wait Strategies
//
//  When a consumer is waiting for a slot to be published, it needs a policy
//  for what to do while spinning. This is the classic latency vs CPU trade-off:
//
//  BusySpinWait   – burn CPU, lowest latency          (HFT hot path)
//  YieldWait      – yield to OS scheduler each iteration
//  SleepWait      – sleep between retries              (background tasks)
// ─────────────────────────────────────────────────────────────────────────────

namespace lmax {

// Spin without giving up the CPU. Best latency, worst throughput under load.
struct BusySpinWait {
    void wait() noexcept {
        // Emit a PAUSE instruction (x86) or YIELD (ARM) to hint the CPU
        // that we are in a spin-wait loop — reduces power and improves
        // memory-order speculation on hyper-threaded cores.
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
        asm volatile("yield" ::: "memory");
#endif
    }
};

// Yield to the OS on each iteration. CPU-friendly, slightly more latency.
struct YieldWait {
    void wait() noexcept {
        std::this_thread::yield();
    }
};

// Sleep for a short duration. Use for background / low-priority consumers.
template <int MicrosecondSleep = 1>
struct SleepWait {
    void wait() noexcept {
        std::this_thread::sleep_for(
            std::chrono::microseconds(MicrosecondSleep));
    }
};

} // namespace lmax
