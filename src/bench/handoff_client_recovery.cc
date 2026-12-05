#include "lock/bench/client.h"
#include "lock/locks/handoff_layout.h"
#include <algorithm>

namespace lock {
bool ClientEngine::markers_drained() const {
    if (!cfg_.deadline.enabled()) return markers_posted_ == markers_completed_;
    const auto& primary = replica_markers_[replacement_ ? 1 : 0];
    if (!primary.pending.empty() || primary.posted != primary.completed) return false;
    return std::all_of(handoffs_pending_.begin(), handoffs_pending_.end(),
                       [](size_t pending) { return pending == 0; });
}

bool ClientEngine::marker_backpressure() const {
    return replica_markers_[replacement_ ? 1 : 0].pending.size() >= marker_credit_;
}

void ClientEngine::queue_replica_marker(uint64_t slot, RequestId request) {
    const size_t leader_index = replacement_ ? 1 : 0;
    for (size_t i = 0; i < replica_markers_.size(); ++i) {
        if (cfg_.leader_only_markers && i != leader_index) continue;
        auto& replica = replica_markers_[i];
        if (replica.unavailable) continue;
        // The leader consumes these markers for retirement. Follower copies
        // speed up takeover, which can also resolve a slot by its deadline.
        if (i != leader_index && replica.pending.size() >= marker_credit_) {
            ++replica.dropped;
            continue;
        }
        replica.pending.emplace_back(slot, request);
        replica.queue_peak = std::max(replica.queue_peak, replica.pending.size());
    }
}

void ClientEngine::post_replica_markers() {
    for (size_t i = 0; i < replica_markers_.size(); ++i) {
        auto& p = replica_markers_[i];
        const NodeId peer = cfg_.replicas[i];
        if (p.pending.empty()) continue;
        const auto bytes = net_.remote_memory_bytes(peer);
        while (!p.pending.empty() && p.posted - p.completed < marker_credit_) {
            const auto room = marker_credit_ - (p.posted - p.completed);
            const auto count = std::min({cfg_.marker_batch, p.pending.size(), static_cast<size_t>(room)});
            const auto end = p.posted + count;
            if (end >= kMarkerTokenBase)
                throw std::runtime_error("replica marker work ID exhausted");
            try {
                if (count == 1) {
                    const auto [slot, request] = p.pending.front();
                    net_.write_inline(peer, request, handoff_marker_offset(bytes, slot, true, cfg_.mu_lanes),
                                      kMarkerTokenBase + end);
                } else {
                    std::array<rdma::InlineWordWrite, rdma::kMaxInlineWordBatch> writes;
                    for (size_t j = 0; j < count; ++j) {
                        const auto [slot, request] = p.pending[j];
                        writes[j] = {handoff_marker_offset(bytes, slot, true, cfg_.mu_lanes), request};
                    }
                    net_.write_inline_word_batch(peer, {writes.data(), count}, kMarkerTokenBase + end);
                }
            } catch (const rdma::PeerUnavailable&) {
                p.disable();
                break;
            }
            if (cfg_.marker_batch > 1) p.batch_ends.push_back(end);
            p.posted = end;
            ++p.posts;
            for (size_t j = 0; j < count; ++j) p.pending.pop_front();
        }
    }
}

void ClientEngine::send_to_leader(const Message& message, size_t lane) {
    try {
        net_.send(leader(), message, 0, true, lane);
    } catch (const rdma::PeerUnavailable&) {
        if (!cfg_.deadline.enabled()) throw;
        // A submission may have reached the old leader. Wait for the
        // barrier or the original deadline before discarding its local state.
    }
}

void ClientEngine::abandon_waiter(size_t slot) {
    auto& op = ops_.at(slot);
    if (!local_cohorts_.empty()) clear_local_owner(slot);
    early_next_.erase(op.request);
    early_start_.erase(op.request);
    early_handoff_.erase(op.request);
    requests_.erase(op.request);
    op.phase = Phase::Idle;
    op.retry_lock = true;
    ++abandoned_;
}

bool ClientEngine::handle_fixed_control(const rdma::Completion& event) {
    const NodeId peer = event.peer;
    const auto node = std::find(cfg_.replicas.begin(), cfg_.replicas.end(), peer);
    if (event.kind == rdma::CompletionKind::PeerFailed) {
        handoffs_pending_.at(peer) = 0;
        if (node != cfg_.replicas.end()) {
            auto& p = replica_markers_.at(static_cast<size_t>(node - cfg_.replicas.begin()));
            p.disable();
            if (cfg_.critical_section_ops && peer == cfg_.replicas.back())
                throw std::runtime_error("protected data replica unavailable");
        }
        return true;
    }
    if (event.kind == rdma::CompletionKind::Send && event.work_id == kHandoffSend) {
        auto& count = handoffs_pending_.at(peer);
        if (!count) throw std::runtime_error("unexpected HANDOFF completion");
        --count;
        return true;
    }
    if (event.kind == rdma::CompletionKind::Write && event.work_id > kMarkerTokenBase &&
        node != cfg_.replicas.end()) {
        auto& p = replica_markers_.at(static_cast<size_t>(node - cfg_.replicas.begin()));
        if (p.unavailable) return true;
        const auto end = event.work_id - kMarkerTokenBase;
        const bool batched = cfg_.marker_batch > 1;
        if (p.completed == p.posted ||
            (batched && (p.batch_ends.empty() || p.batch_ends.front() != end)) ||
            (!batched && end != p.completed + 1))
            throw std::runtime_error("out-of-order replica marker completion");
        if (batched) p.batch_ends.pop_front();
        p.completed = end;
        ++p.cqes;
        return true;
    }
    if (event.kind != rdma::CompletionKind::Receive) return false;
    if (event.message.sender != peer) throw std::runtime_error("message sender mismatch");
    if (message_kind(event.message) == Kind::RecoveryReady) {
        const size_t lane = event.message.lane;
        if (peer != cfg_.replicas[1] || event.lane || lane >= cfg_.mu_lanes)
            throw std::runtime_error("invalid recovery ready sender or lane");
        if (recovery_ready_[lane]) {
            if (recovery_prefix_[lane] != event.message.position)
                throw std::runtime_error("inconsistent recovered lane boundary");
            return true;
        }
        recovery_ready_[lane] = true;
        recovery_prefix_[lane] = event.message.position;
        if (++recovery_lanes_ready_ != cfg_.mu_lanes) return true;
        replacement_ = peer;
        // Takeover has fenced the original leader. Its inline marker WRs
        // no longer consume client credits, even if their CQEs never arrive.
        replica_markers_.front().disable();
        stop_sent_ = 0;
        server_stopped_ = false;
        // The replacement has resolved every possible old acquisition.
        // Only locally unstarted operations may be retried.
        for (size_t i = 0; i < ops_.size(); ++i)
            if (ops_[i].phase == Phase::WaitOrder && !ops_[i].started)
                abandon_waiter(i);
        retired_.clear();
        return true;
    }
    return replacement_ && peer == cfg_.replicas.front();
}

} // namespace lock
