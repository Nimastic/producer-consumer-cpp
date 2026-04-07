#pragma once
// ═══════════════════════════════════════════════════════════════════════════
//  STEP 1 — SPSC Lock-Free Ring Buffer  (build this from scratch)
//
//  Goal: understand the EXACT invariants before looking at the reference.
//
//  Build checklist (from ROADMAP Phase 1):
//    [_] Slot struct with atomic seq + T data
//    [_] alignas(64) on tail_, head_, and Slot
//    [_] push(): check seq==tail_(acquire), write data, store seq=tail_+1 (release)
//    [_] pop():  check seq==head_+1(acquire), read data, store seq=head_+N (release)
//    [_] static_assert power-of-2
//    [_] static_assert trivially_copyable
//
//  Key question to answer BEFORE writing a line:
//    Why does pop() write (head_ + N) and NOT (head_ + 1)?
//    → Because the same physical slot (index = seq & (N-1)) will be reused
//      on the NEXT round. Writing head_+N sets the sequence to the value the
//      producer will check for in the NEXT wrap-around iteration.
//      Without this, the producer would see seq==tail_ immediately (as if the
//      slot were always empty) — a race condition that causes data loss.
//
//  Draw the state machine on paper first:
//
//    EMPTY:   slot.seq == index          (producer can write)
//    FULL:    slot.seq == index + 1      (consumer can read)
//    FREED:   slot.seq == index + N      (next round: producer can write again)
//
//  The sequence number is the ONLY synchronisation primitive in the hot path.
//  There is no mutex. There is no CAS. There is one acquire/release pair.
// ═══════════════════════════════════════════════════════════════════════════

#include <atomic>
#include <cstddef>
#include <type_traits>

namespace scratch {

static constexpr std::size_t CACHE_LINE = 64;

// ── YOUR TASK ─────────────────────────────────────────────────────────────
//
// Implement SPSCRingBuffer<T, N> below.
//
// Interface to implement:
//   bool push(const T& val)   → returns false if full  (non-blocking)
//   bool pop(T& out)          → returns false if empty (non-blocking)
//   std::size_t size()
//   bool empty() / bool full()
//   static constexpr std::size_t capacity()
//
// Rules:
//   - No mutexes, no condition variables, no CAS anywhere
//   - N must be a power of 2 (enforce with static_assert)
//   - T must be trivially copyable (enforce with static_assert)
//   - head_ and tail_ on SEPARATE cache lines (alignas(64))
//   - Each Slot must be cache-line aligned too
//
// Hints:
//   - slot index = seq & (N - 1)            ← cheaper than modulo
//   - producer reads tail_ with relaxed      ← it owns this variable
//   - producer checks slot.seq with acquire  ← needs to see consumer's release
//   - producer stores seq with release       ← consumer needs to see our write
//   - consumer reads head_ with relaxed      ← it owns this variable
//   - consumer checks slot.seq with acquire  ← needs to see producer's release
//   - consumer stores seq with release       ← producer needs to see our write
//
template <typename T, std::size_t N>
class SPSCRingBuffer {
    // Write your implementation here ↓
    //
    // struct alignas(CACHE_LINE) Slot { ... };
    // alignas(CACHE_LINE) std::atomic<std::size_t> tail_{0};
    // alignas(CACHE_LINE) std::atomic<std::size_t> head_{0};
    // Slot slots_[N];
};

} // namespace scratch

// ═══════════════════════════════════════════════════════════════════════════
//  ONCE you've written it above, compile and test with step1_test.cpp
//  ONLY THEN read step1_annotated.hpp to compare your version with the
//  reference and understand any differences.
// ═══════════════════════════════════════════════════════════════════════════
