#include "lock/locks/mu_compact_log.h"
#include "lock/locks/handoff_layout.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <stdexcept>

namespace lock {
namespace {
size_t deadline_publication_credits(size_t records) {
    static_assert(MuCompactLog::max_publication * kHandoffDeadlineRecordBytes <=
                  rdma::kMaxPublicationPayloadWrites * rdma::kInlineWriteBytes);
    if (!records || records > MuCompactLog::max_publication)
        throw std::invalid_argument("invalid fixed Handoff publication size");
    const size_t payload_writes = (records * kHandoffDeadlineRecordBytes + rdma::kInlineWriteBytes - 1) /
                                  rdma::kInlineWriteBytes;
    // Budget for the worst case even if a follower stops completing writes.
    const size_t queue_budget = rdma::kSendQueueDepth - MuCompactLog::expiry_write_credits;
    return std::min<size_t>(256, queue_budget / (payload_writes + 1));
}

size_t log_capacity(size_t memory, size_t limit) {
    const size_t reserve = rdma::kv_reserve(memory) + 16ULL * 1024 * 1024;
    if (memory <= rdma::kLogOffset + reserve)
        throw std::invalid_argument("compact log memory too small");
    const size_t capacity = (memory - reserve - rdma::kLogOffset) / sizeof(uint64_t);
    if (limit > capacity)
        throw std::invalid_argument("compact log capacity exceeds registered region");
    return limit ? limit : capacity;
}
std::vector<NodeId> follower_ids(NodeId self, std::vector<NodeId> replicas) {
    if ((replicas.size() != 3 && replicas.size() != 5) ||
        std::find(replicas.begin(), replicas.end(), self) == replicas.end())
        throw std::invalid_argument("Mu requires three or five replicas including leader");
    std::sort(replicas.begin(), replicas.end());
    if (std::adjacent_find(replicas.begin(), replicas.end()) != replicas.end())
        throw std::invalid_argument("duplicate replica");
    replicas.erase(std::find(replicas.begin(), replicas.end(), self));
    return replicas;
}
} // namespace

MuCompactLog::MuCompactLog(rdma::Transport& net, std::vector<NodeId> replicas,
                           size_t window, size_t capacity_limit,
                           size_t lane, size_t lane_count, HandoffDeadline deadline,
                           uint64_t recovered, NodeId old_leader, size_t publication_limit)
    : net_(net), followers_(follower_ids(net.self(), std::move(replicas))),
      ring_(window), layout_(log_capacity(net.memory_bytes(), capacity_limit),
                            lane, lane_count),
      progress_(followers_.size(), recovered, deadline.enabled() ? deadline_publication_credits(publication_limit) :
                ReplicationProgress::max_outstanding_batches), lane_(lane), lane_count_(lane_count),
      publication_limit_(publication_limit), applied_(recovered),
      deadline_(deadline), failed_(followers_.size(), false) {
    if (deadline_.enabled() && (window > 256 || followers_.size() != 2 || !deadline_.epoch_ns))
        throw std::invalid_argument("deadline replication requires three replicas, an epoch and a window <= 256");
    if (!deadline_.enabled() && (!publication_limit || publication_limit > max_batch))
        throw std::invalid_argument("invalid legacy replication batch size");
    if (recovered > layout_.capacity())
        throw std::out_of_range("recovered prefix exceeds log capacity");
    if (old_leader) on_peer_failed(old_leader);
    if (!window || window > 4096)
        throw std::invalid_argument("invalid Mu log pipeline window");
    // All participants must use identical physical offsets. Do not allow
    // unequal MR sizes to create divergent lane partitions.
    for (NodeId peer : followers_)
        if (net_.remote_memory_bytes(peer) != net_.memory_bytes())
            throw std::invalid_argument("replicas have different log memory sizes");
}

size_t MuCompactLog::available() const {
    if (!progress_.can_post()) return 0;
    return std::min(publication_limit_, ring_.size() - inflight());
}

void MuCompactLog::append_batch(std::span<const Message> mutations) {
    if (mutations.empty() || mutations.size() > available())
        throw std::runtime_error("invalid compact log batch size");
    const uint64_t begin = progress_.posted();
    const uint64_t end = begin + mutations.size();
    const uint64_t first = layout_.global_slot(begin);
    (void)layout_.global_slot(end - 1); // Validate the whole range before posting.
    const bool fixed = deadline_.enabled();
    const size_t stride = fixed ? kHandoffDeadlineRecordBytes : sizeof(uint64_t);
    const size_t offset = rdma::kLogOffset + first * stride;
    std::array<uint64_t, max_batch> words;
    std::array<std::byte, max_publication * kHandoffDeadlineRecordBytes> records;
    for (size_t i = 0; i < mutations.size(); ++i) {
        const auto& command = mutations[i];
        if (fixed) pack_handoff_record(records.data() + i * stride, command, deadline_);
        else words[i] = pack_mu_command(command);
        ring_[(begin + i) % ring_.size()] = {begin + i, command};
    }
    const size_t bytes = mutations.size() * stride;
    std::memcpy(net_.at(offset, bytes), fixed ? static_cast<const void*>(records.data())
                                             : static_cast<const void*>(words.data()), bytes);
    // Only completion of the ordered frontier WRITE contributes to commitment.
    for (size_t i = 0; i < followers_.size(); ++i) {
        if (failed_[i]) continue;
        const NodeId peer = followers_[i];
        if (!fixed) {
            net_.write_inline_words(peer, {words.data(), mutations.size()}, offset, end, lane_);
            continue;
        }
        try {
            net_.write_published_records(peer, {records.data(), bytes}, offset,
                handoff_frontier_offset(net_.memory_bytes(), lane_, lane_count_), end, lane_);
        } catch (const rdma::PeerUnavailable&) {
            on_peer_failed(peer);
        }
    }
    progress_.posted(end);
}

std::optional<NodeId> MuCompactLog::isolate_stalled_follower(Clock::time_point now) {
    if (!deadline_.enabled()) return std::nullopt;
    for (size_t i = 0; i < followers_.size(); ++i) {
        auto& stall = follower_stalls_[i];
        if (!progress_.can_isolate_follower(i)) {
            stall.reset();
            continue;
        }
        const auto completed = progress_.completed_by(i);
        if (!stall || stall->completed != completed) {
            stall = FollowerStall{now, completed};
            continue;
        }
        if (now - stall->since < follower_stall_timeout) continue;

        // The other follower already has the full published prefix.
        // Only this lane's QP is closed. Published slots remain immutable.
        const auto peer = followers_[i];
        net_.quarantine_replication_lane(peer, lane_);
        on_peer_failed(peer);
        stall.reset();
        return peer;
    }
    return std::nullopt;
}

void MuCompactLog::on_peer_failed(NodeId peer) {
    const auto found = std::find(followers_.begin(), followers_.end(), peer);
    if (!deadline_.enabled() || found == followers_.end())
        throw std::runtime_error("unexpected replication peer failure");
    const size_t index = static_cast<size_t>(found - followers_.begin());
    failed_[index] = true;
    progress_.fail(index);
}

void MuCompactLog::on_write_complete(NodeId peer, WorkId id) {
    const auto found = std::find(followers_.begin(), followers_.end(), peer);
    if (found == followers_.end())
        throw std::runtime_error("compact log completion from non-follower");
    progress_.completed(static_cast<size_t>(found - followers_.begin()), id);
}

std::optional<Committed> MuCompactLog::next_committed() {
    if (applied_ == progress_.committed()) return std::nullopt;
    auto& entry = ring_[applied_ % ring_.size()];
    if (entry.slot != applied_)
        throw std::runtime_error("compact log slot ordering violation");
    const uint64_t global = layout_.global_slot(applied_);
    ++applied_;
    return Committed{global, entry.command};
}
} // namespace lock
