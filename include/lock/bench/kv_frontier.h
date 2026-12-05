#pragma once
#include "lock/bench/kv_workload.h"
#include "lock/bench/trace_profile.h"
#include <array>

namespace lock {
// The shape is fixed across both archived clients in this experiment.
class FrontierKv {
public:
    TraceProfile profile;
    static constexpr size_t scratch = 16ULL << 20;

    static void initialize(rdma::Transport& net, size_t count, TraceProfile profile) {
        const size_t shard=0, shards=1;
        const size_t width=profile.width, key_bytes=profile.key_bytes, value_bytes=profile.value_bytes();
        const size_t records = count / shards + (shard < count % shards);
        const size_t bytes = records * width;
        if (bytes > rdma::kKvReserve || net.memory_bytes() < rdma::kKvReserve + scratch)
            throw std::runtime_error("KV table exceeds reserved region");
        void* table = net.at(net.memory_bytes() - scratch - rdma::kKvReserve, bytes);
        std::memset(table, 0, bytes);
        KvKeys(count, key_bytes).initialize_keys(table, value_bytes, shard, shards);
    }

    FrontierKv(rdma::Transport& net, size_t count, const std::vector<NodeId>& nodes,
               size_t slots, TraceProfile p)
        : profile(p), net_(net), keys_(count, p.key_bytes), value_(p.value_bytes()),
          slots_(slots), buffer_(static_cast<unsigned char*>(net.allocate(slots * p.width, 64))) {
        std::mt19937_64 rng(net.self());
        for (auto& b : value_) b = rng() & 0xff;
        for (size_t key = 0; key < count; ++key) {
            NodeId node = nodes.front();
            locations_.push_back({node, net.remote_memory_bytes(node) - scratch - rdma::kKvReserve + key * p.width});
        }
    }
    void prepare(size_t slot, LockId key, bool get) {
        auto& s = slots_[slot];
        s = {key, get, false};
        if (!get) {
            auto* record = buffer_ + slot * profile.width;
            std::memcpy(record, keys_.key(key).data(), profile.key_bytes);
            std::memcpy(record + profile.key_bytes, value_.data(), value_.size());
        }
    }
    void post(size_t slot, WorkId token) {
        const auto& s = slots_[slot];
        const auto& loc = locations_[s.key];
        auto* record = buffer_ + slot * profile.width;
        if (s.get) net_.read_range(loc.node, record, profile.width, loc.offset, token);
        else net_.write(loc.node, record, profile.width, loc.offset, token);
    }
    void on_completion(size_t slot, const rdma::Completion& event) {
        auto& s = slots_[slot];
        if (s.done || event.peer != locations_[s.key].node ||
            event.kind != (s.get ? rdma::CompletionKind::Read : rdma::CompletionKind::Write))
            throw std::runtime_error("unexpected protected transfer completion");
        if (s.get && !checked_key_) {
            if (std::memcmp(buffer_ + slot * profile.width, keys_.key(s.key).data(), profile.key_bytes))
                throw std::runtime_error("GET returned an incorrect indexed key");
            checked_key_ = true;
        }
        s.done = true;
    }
    bool finished_get(size_t slot) const {
        const auto& s = slots_[slot];
        if (!s.done) throw std::runtime_error("finished lock operation without a completed KV transfer");
        return s.get;
    }
private:
    struct Location { NodeId node; size_t offset; };
    struct Slot { LockId key; bool get, done; };
    rdma::Transport& net_;
    KvKeys keys_;
    std::vector<unsigned char> value_;
    std::vector<Location> locations_;
    std::vector<Slot> slots_;
    unsigned char* buffer_;
    bool checked_key_ = false;
};
}

