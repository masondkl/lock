#include "lock/locks/handoff_state.h"
#include <algorithm>
#include <stdexcept>
namespace lock {
namespace {
uint64_t check_time(uint64_t start, uint64_t delay) {
    return start + std::min(delay, std::numeric_limits<uint64_t>::max() - start);
}
}
HandoffState::HandoffState(size_t locks, size_t window, bool gc, HandoffDeadline deadline,
                           bool track_retirement)
    : window_(window), gc_(gc), deadline_(deadline), track_retirement_(track_retirement), locks_(locks) {
    if (!locks || !window) throw std::invalid_argument("empty handoff locks or window");
}
void HandoffState::admit_waiting(State& state, HandoffStep& out) {
    while (!state.waiting.empty() &&
           state.prepared.size() + state.uncommitted < window_) {
        Message m = state.waiting.front();
        state.waiting.pop_front();
        ++state.uncommitted;
        out.append.push_back(m);
    }
}
HandoffStep HandoffState::admit(const Message& acquire) {
    if (message_kind(acquire) != Kind::Acquire || acquire.request == 0 ||
        acquire.lock_id >= locks_.size())
        throw std::runtime_error("invalid handoff acquire");
    auto& state = locks_[acquire.lock_id];
    state.waiting.push_back(acquire);
    HandoffStep out;
    admit_waiting(state, out);
    return out;
}
std::vector<Action> HandoffState::committed(const Committed& item) {
    const auto& command = item.command;
    if (message_kind(command) != Kind::Acquire || command.lock_id >= locks_.size())
        throw std::runtime_error("unexpected handoff commit");
    auto& state = locks_[command.lock_id];
    if (!state.uncommitted || state.prepared.size() >= window_)
        throw std::runtime_error("handoff reservation invariant violated");
    --state.uncommitted;
    RequestId predecessor = state.prepared.empty() ? 0 : state.prepared.back().request;
    uint64_t predecessor_position = state.prepared.empty() ? 0 :
                                    state.prepared.back().position;
    uint64_t position = state.next_position++;
    state.prepared.push_back({command.request, position, item.global_slot,
                              command.deadline_ns, predecessor != 0});
    if (track_retirement_)
        state.check_at_ns = std::min(state.check_at_ns, check_time(command.deadline_ns, deadline_.error_ns));
    if (state.prepared.size() == 1) {
        if (state.active_index != static_cast<size_t>(-1))
            throw std::runtime_error("duplicate active handoff lock");
        state.active_index = active_locks_.size();
        active_locks_.push_back(command.lock_id);
    }
    Message order = message(Kind::Order, 0, command.lock_id, command.request);
    order.other = predecessor;
    order.position = position;
    order.value = item.global_slot;
    std::vector<Action> result{{request_node(command.request), order}};
    if (predecessor != 0 && !deadline_.leader_mediated) {
        // ORDER with no predecessor already conveys a committed, immediately
        // active ownership slot; no separate START RPC is necessary.
        // When there is a predecessor, notify it about the next owner.
        Message next = message(Kind::Next, 0, command.lock_id, predecessor);
        next.other = command.request;
        next.position = predecessor_position;
        next.value = position;
        result.push_back({request_node(predecessor), next});
    }
    return result;
}
void HandoffState::retire_one(
    size_t lock_id,
    const ReadMarker& read_marker, uint64_t now,
    const WriteMarker& write_marker, HandoffStep& out) {
    if (lock_id >= locks_.size())
        throw std::out_of_range("handoff retirement lock ID out of range");
    auto& state = locks_[lock_id];
    if (state.active_index == static_cast<size_t>(-1)) return;
    if (state.active_index >= active_locks_.size() ||
        active_locks_[state.active_index] != lock_id || state.prepared.empty())
        throw std::runtime_error("invalid active handoff lock index");
    uint64_t next_check = std::numeric_limits<uint64_t>::max();
    if (deadline_.enabled()) {
        for (const auto& entry : state.prepared) {
            if (deadline_.expired(now, entry.deadline_ns)) {
                if (!read_marker(entry.log_slot)) {
                    write_marker(entry.log_slot, entry.request);
                    out.expired.emplace_back(entry.log_slot, entry.request);
                }
            } else if (track_retirement_) {
                next_check = std::min(next_check, check_time(entry.deadline_ns, deadline_.error_ns));
            }
        }
    }
    while (!state.prepared.empty()) {
        const auto& head = state.prepared.front();
        const uint64_t marker = read_marker(head.log_slot);
        if (!marker) break;
        if (marker != head.request)
            throw std::runtime_error("release-marker request mismatch: fail closed");
        // A committed successor already caused a unique NEXT to be queued.
        // Only the last prepared owner needs explicit no-successor proof.
        if (!gc_ || state.prepared.size() == 1) {
            Message ack = message(Kind::ReleaseAck, 0, lock_id, head.request);
            ack.position = head.position;
            out.actions.push_back({request_node(head.request), ack});
        }
        state.prepared.pop_front();
    }
    if (deadline_.enabled() && !state.prepared.empty()) {
        auto& head = state.prepared.front();
        if (head.had_predecessor && !head.fallback_sent) {
            if (!head.head_since) head.head_since = now;
            // Plain handoff gets a head start. The prefix check above is
            // the authority for this grant, regardless of the delay.
            if (deadline_.leader_mediated ||
                (now >= head.head_since && now - head.head_since >= deadline_.fallback_ns)) {
                Message grant = message(Kind::Grant, 0, lock_id, head.request);
                grant.position = head.position;
                out.actions.push_back({request_node(head.request), grant});
                head.fallback_sent = true;
            } else if (track_retirement_) {
                next_check = std::min(next_check, check_time(head.head_since, deadline_.fallback_ns));
            }
        }
    }
    admit_waiting(state, out);
    if (state.prepared.empty()) {
        if (track_retirement_) state.check_at_ns = std::numeric_limits<uint64_t>::max();
        // Swap-remove rather than shifting a potentially large active list.
        const size_t index = state.active_index;
        const size_t moved = active_locks_.back();
        active_locks_[index] = moved;
        locks_[moved].active_index = index;
        active_locks_.pop_back();
        state.active_index = static_cast<size_t>(-1);
    } else if (track_retirement_) state.check_at_ns = next_check;
}
HandoffRetirementWatch HandoffState::retirement_watch(LockId lock_id) const {
    const auto& state = locks_.at(lock_id);
    if (state.prepared.empty()) return {};
    return {state.prepared.front().log_slot + 1, state.check_at_ns};
}
HandoffStep HandoffState::retire_lock(
    LockId lock_id, const ReadMarker& read_marker, uint64_t now,
    const WriteMarker& write_marker) {
    HandoffStep out;
    retire_one(lock_id, read_marker, now, write_marker, out);
    return out;
}
HandoffStep HandoffState::retire(
    const ReadMarker& read_marker, uint64_t now, const WriteMarker& write_marker) {
    HandoffStep out;
    size_t i = 0;
    while (i < active_locks_.size()) {
        const size_t current = active_locks_[i];
        retire_one(current, read_marker, now, write_marker, out);
        // Retired entries swap the last active lock into the current slot.
        // Revisit that slot to avoid skipping a holder.
        if (i < active_locks_.size() && active_locks_[i] == current)
            ++i;
    }
    return out;
}
} // namespace lock
