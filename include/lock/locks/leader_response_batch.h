#pragma once
#include "lock/locks/lane_layout.h"
#include "lock/locks/retirement_gc.h"
#include "lock/locks/mu_state.h"
#include "lock/locks/spsc_queue.h"
#include "lock/rdma/transport.h"
#include <algorithm>
#include <array>
#include <chrono>
#include "lock/rdma/completion_prefix.h"
#include <span>
#include <stdexcept>
#include <vector>

namespace lock {
// Owned exclusively by a lane's communication worker. Group already queued
// actions by destination, preserving FIFO order on each client QP. A tail
// CQE retires all WRs through its exclusive posted-count token. Reserve
// ample SQ space for the lane-zero READY/STOP control messages.
class LeaderResponseBatch {
public:
    using Clock = std::chrono::steady_clock;
    static constexpr auto release_ack_delay = std::chrono::microseconds(16);
    static constexpr size_t drain_limit = 64;
    static constexpr size_t sq_credit = 512;
    LeaderResponseBatch(rdma::Transport& net, NodeId self,
                        const std::vector<NodeId>& clients, size_t lane,
                        size_t lane_count, size_t batch_size, bool gc = false,
                        bool recover_disconnects = false, bool batch_release_acks = false)
        : net_(net), self_(self), lane_(lane), lane_count_(lane_count),
          batch_size_(batch_size), gc_(gc), recover_disconnects_(recover_disconnects),
          batch_release_acks_(batch_release_acks), peers_(clients.size()) {
        if (!batch_size || batch_size > drain_limit)
            throw std::invalid_argument("invalid leader communication batch");
        index_.fill(-1);
        for (size_t i = 0; i < clients.size(); ++i) {
            const auto peer = clients[i];
            if (!peer || peer >= index_.size() || index_[peer] != -1)
                throw std::invalid_argument("invalid leader client list");
            index_[peer] = static_cast<int>(i);
            peers_[i].peer = peer;
            peers_[i].messages.reserve(drain_limit);
        }
    }
    void completed(NodeId peer, WorkId end) {
        if (!end) return; // Individual barrier SENDs use token zero.
        client(peer).progress.complete(end);
    }
    template <size_t Capacity>
    size_t drain(SpscQueue<Action, Capacity>& queue, Clock::time_point now = {}) {
        // Bound staging to one drain batch. If a client runs out of credits,
        // keep the unsent suffix and poll CQ again; never reorder its actions.
        if (!staged_) {
            Action a{};
            size_t consumed = 0;
            while (consumed < drain_limit && queue.try_pop(a)) {
                ++consumed;
                if (lock_lane(a.message.lock_id, lane_count_) != lane_)
                    throw std::runtime_error("leader response routed to wrong lane");
                a.message.sender = self_;
                auto& p = client(a.destination);
                if (recover_disconnects_ && net_.peer_failed(p.peer)) continue;
                if ((gc_ || batch_release_acks_) && message_kind(a.message) == Kind::ReleaseAck) {
                    if (request_node(a.message.request) != a.destination)
                        throw std::runtime_error("GC action destination mismatch");
                    if (batch_release_acks_ && !p.gc_count) {
                        if (now == Clock::time_point{}) now = Clock::now();
                        p.flush_at = now + release_ack_delay;
                        ++pending_ack_peers_;
                    }
                    p.gc_ids[p.gc_count++] = a.message.request;
                    if (p.gc_count == p.gc_ids.size()) flush_gc(p);
                } else {
                    p.messages.push_back(a.message);
                    ++staged_;
                }
            }
            // Flush even singletons. A GC packet never overtakes an earlier
            // NEXT on its QP and only contains no-successor retirements.
            if (gc_) for (auto& p : peers_) flush_gc(p);
        }
        if (pending_ack_peers_) {
            if (now == Clock::time_point{}) now = Clock::now();
            // Append behind any staged NEXT on this QP. Even without new
            // traffic, a partial ACK batch flushes once its timer is due.
            for (auto& p : peers_)
                if (p.gc_count && now >= p.flush_at) flush_gc(p);
        }
        if (!staged_) return 0;
        size_t sent = 0;
        for (auto& p : peers_) {
            if (recover_disconnects_ && net_.peer_failed(p.peer)) {
                staged_ -= p.messages.size() - p.cursor;
                p.messages.clear();
                p.cursor = 0;
                continue;
            }
            while (p.cursor < p.messages.size()) {
                const size_t room = sq_credit -
                    (p.progress.posted() - p.progress.completed());
                const size_t count = std::min({room, batch_size_,
                                               p.messages.size() - p.cursor});
                if (!count) break;
                const WorkId end = p.progress.posted() + count;
                try {
                    net_.send_batch(p.peer, {p.messages.data() + p.cursor, count}, end, lane_);
                } catch (const rdma::PeerUnavailable&) {
                    if (!recover_disconnects_) throw;
                    staged_ -= p.messages.size() - p.cursor;
                    p.cursor = p.messages.size();
                    break;
                }
                p.progress.post(end);
                p.cursor += count;
                sent += count;
                staged_ -= count;
            }
            if (p.cursor == p.messages.size()) {
                p.messages.clear();
                p.cursor = 0;
            }
        }
        return sent;
    }
private:
    struct PeerState {
        NodeId peer = 0;
        std::vector<Message> messages;
        size_t cursor = 0;
        rdma::CompletionPrefix<sq_credit> progress;
        GcIds gc_ids{};
        size_t gc_count = 0;
        Clock::time_point flush_at{};
    };
    void flush_gc(PeerState& p) {
        if (!p.gc_count) return;
        p.messages.push_back(retirement_gc_message(
            self_, lane_, {p.gc_ids.data(), p.gc_count}));
        p.gc_count = 0;
        if (batch_release_acks_) --pending_ack_peers_;
        ++staged_;
    }
    PeerState& client(NodeId peer) {
        if (peer >= index_.size() || index_[peer] == -1)
            throw std::runtime_error("response or completion for unknown client");
        return peers_[static_cast<size_t>(index_[peer])];
    }
    rdma::Transport& net_;
    NodeId self_;
    size_t lane_, lane_count_, batch_size_, staged_ = 0;
    bool gc_, recover_disconnects_, batch_release_acks_;
    size_t pending_ack_peers_ = 0;
    std::array<int, 256> index_;
    std::vector<PeerState> peers_;
};
} // namespace lock
