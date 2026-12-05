#pragma once
#include "lock/locks/handoff_state.h"
#include "lock/locks/spsc_queue.h"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

namespace lock {
// One scanner and one lane owner. Watches are hints: the owner always
// rechecks the current queue, marker ID and deadlines before changing state.
class HandoffRetirementScanner {
public:
    HandoffRetirementScanner(size_t locks, size_t lane, size_t lanes)
        : lane_(lane), lanes_(lanes), watches_((locks + lanes - 1 - lane) / lanes) {}

    void watch(LockId key, HandoffRetirementWatch watch) {
        auto& entry = watches_[key / lanes_];
        if (entry.check_at_ns.load(std::memory_order_relaxed) != watch.check_at_ns)
            entry.check_at_ns.store(watch.check_at_ns, std::memory_order_relaxed);
        if (entry.slot.load(std::memory_order_relaxed) != watch.head_slot_plus_one)
            entry.slot.store(watch.head_slot_plus_one, std::memory_order_release);
    }

    void scan(std::span<uint64_t> markers, uint64_t now) {
        for (size_t visited = 0; visited < watches_.size(); ++visited) {
            const size_t index = cursor_;
            if (++cursor_ == watches_.size()) cursor_ = 0;
            auto& entry = watches_[index];
            const auto slot = entry.slot.load(std::memory_order_acquire);
            if (!slot || entry.pending.load(std::memory_order_acquire)) continue;
            if (entry.check_at_ns.load(std::memory_order_relaxed) > now &&
                !std::atomic_ref<uint64_t>(markers[slot - 1]).load(std::memory_order_acquire)) continue;
            entry.pending.store(true, std::memory_order_relaxed);
            if (!ready_.try_push(static_cast<LockId>(index * lanes_ + lane_))) {
                entry.pending.store(false, std::memory_order_relaxed);
                // Start here next time so a full queue cannot starve later keys.
                cursor_ = index;
                break;
            }
        }
    }

    bool try_pop(LockId& key) { return ready_.try_pop(key); }
    void done(LockId key) { watches_[key / lanes_].pending.store(false, std::memory_order_release); }

private:
    struct Watch {
        std::atomic<uint64_t> slot{0};
        std::atomic<uint64_t> check_at_ns{std::numeric_limits<uint64_t>::max()};
        std::atomic<bool> pending{false};
    };
    size_t lane_, lanes_, cursor_ = 0;
    std::vector<Watch> watches_;
    SpscQueue<LockId> ready_;
};
} // namespace lock
