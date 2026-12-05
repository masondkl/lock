#pragma once
#include "lock/locks/handoff_deadline.h"
#include "lock/locks/mu_state.h"
#include "lock/locks/replicated_log.h"
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <vector>
namespace lock {
struct HandoffStep {
    std::vector<Action> actions;
    std::vector<Message> append;
    std::vector<std::pair<uint64_t, RequestId>> expired;
};
struct HandoffRetirementWatch {
    uint64_t head_slot_plus_one = 0;
    uint64_t check_at_ns = std::numeric_limits<uint64_t>::max();
};
class HandoffState {
public:
    HandoffState(size_t locks, size_t prepared_window, bool gc = false,
                 HandoffDeadline deadline = {}, bool track_retirement = false);
    HandoffStep admit(const Message& acquire);
    std::vector<Action> committed(const Committed& item);
    using ReadMarker = std::function<uint64_t(uint64_t)>;
    using WriteMarker = std::function<void(uint64_t, RequestId)>;
    HandoffStep retire(const ReadMarker& read_marker, uint64_t now = 0,
                       const WriteMarker& write_marker = {});
    // Check just the committed holder(s) of this lock, particularly before
    // assigning a predecessor to a newly committed request on the same lock.
    HandoffStep retire_lock(LockId lock_id,
                            const ReadMarker& read_marker, uint64_t now = 0,
                            const WriteMarker& write_marker = {});
    HandoffRetirementWatch retirement_watch(LockId lock_id) const;
private:
    struct Entry {
        RequestId request;
        uint64_t position, log_slot, deadline_ns;
        bool had_predecessor;
        bool fallback_sent = false;
        uint64_t head_since = 0;
    };
    struct State {
        uint64_t next_position = 0;
        size_t uncommitted = 0;
        std::deque<Entry> prepared;
        std::deque<Message> waiting;
        uint64_t check_at_ns = std::numeric_limits<uint64_t>::max();
        // O(1) removal from the list of locks that have a committed holder.
        size_t active_index = static_cast<size_t>(-1);
    };
    size_t window_;
    bool gc_;
    HandoffDeadline deadline_;
    bool track_retirement_;
    std::vector<State> locks_;
    // Only locks with committed, not-yet-retired entries need marker polling.
    // The replication thread exclusively owns this list and every State.
    std::vector<size_t> active_locks_;
    void admit_waiting(State& state, HandoffStep& out);
    void retire_one(size_t lock_id,
                    const ReadMarker& read_marker, uint64_t now,
                    const WriteMarker& write_marker, HandoffStep& out);
};
} // namespace lock
