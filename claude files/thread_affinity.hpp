#pragma once
#include <thread>
#include <cstdio>

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

// ─────────────────────────────────────────────────────────────────────────────
//  Thread affinity / core pinning
//
//  In production HFT, threads are pinned to isolated CPU cores to:
//    1. Eliminate OS scheduler jitter (no involuntary preemption)
//    2. Keep data hot in L1/L2 on that core
//    3. Prevent two hot-path threads from sharing a core (false sharing
//       of the run queue, not just cache lines)
//
//  Linux setup: isolcpus=2,3 in GRUB cmdline removes cores 2+3 from the
//  scheduler pool entirely. Then pin your producer to core 2, consumer to 3.
//
//  Usage:
//    pin_thread(producer_thread, 2);
//    pin_thread(consumer_thread, 3);
// ─────────────────────────────────────────────────────────────────────────────

namespace lmax {

inline bool pin_thread(std::thread& t, int core_id) {
#ifdef __linux__
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    int rc = pthread_setaffinity_np(t.native_handle(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
        std::fprintf(stderr, "[pin_thread] failed to pin to core %d (rc=%d). "
                             "Need root or CAP_SYS_NICE, or cores not isolated.\n",
                     core_id, rc);
        return false;
    }
    return true;
#else
    (void)t; (void)core_id;
    std::fprintf(stderr, "[pin_thread] core pinning not supported on this OS\n");
    return false;
#endif
}

// Pin the calling thread (no std::thread handle needed)
inline bool pin_this_thread(int core_id) {
#ifdef __linux__
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
        std::fprintf(stderr, "[pin_this_thread] failed (rc=%d)\n", rc);
        return false;
    }
    return true;
#else
    (void)core_id;
    return false;
#endif
}

inline int cpu_count() {
#ifdef __linux__
    return (int)std::thread::hardware_concurrency();
#else
    return 1;
#endif
}

} // namespace lmax
