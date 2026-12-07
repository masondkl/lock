#pragma once
#include "lock/bench/kv_workload.h"

namespace lock {
// An indexed record is one contiguous key/value transfer under its assigned lock.
class FrontierKv {
public:
    static constexpr size_t scratch = 16ULL << 20;

    static void initialize(rdma::Transport& net, size_t count, size_t shard, size_t shards, const KvOptions& options) {
        if (kTwitterLayout) {
            if (shard != 0) return;
            shards = 1;
        }
        const auto width = options.width(count, shards);
        const size_t records = count / shards + (shard < count % shards);
        const size_t bytes = records * width;
        const size_t start = table_base(net.memory_bytes());
        void* table = kTwitterLayout ? net.at(start, bytes) : net.allocate(bytes, 64);
        if (table != net.at(start, bytes))
            throw std::runtime_error("unexpected KV allocation offset");
        std::memset(table, 0, bytes);
        KvKeys(count, options.key_bytes).initialize_keys(table, options.value_bytes, shard, shards);
    }

    FrontierKv(rdma::Transport& net, size_t count, const std::vector<NodeId>& nodes,
               size_t slots, uint64_t seed, const KvOptions& options)
        : options_(options), width_(options.width(count, nodes.size(), slots)), keys_(count, options.key_bytes), mix_(seed ^ (uint64_t{net.self()} << 16)),
          value_(options.value_bytes), slots_(slots), buffer_(static_cast<unsigned char*>(net.allocate(slots * width_, 64))) {
        std::mt19937_64 rng(net.self());
        for (auto& b : value_) b = rng() & 0xff;
        const size_t shards = kTwitterLayout ? 1 : nodes.size();
        for (size_t key = 0; key < count; ++key) {
            NodeId node = nodes.at(key % shards);
            locations_.push_back({node, table_base(net.remote_memory_bytes(node)) + key / shards * width_});
        }
    }
    bool choose_get() { return std::uniform_int_distribution<unsigned>(0, 99)(mix_) < options_.get_percent; }
    void prepare(size_t slot, LockId key, bool get) {
        auto& s = slots_[slot];
        s = {key, get, false};
        if (!get) {
            auto* record = buffer_ + slot * width_;
            std::memcpy(record, keys_.key(key).data(), options_.key_bytes);
            std::memcpy(record + options_.key_bytes, value_.data(), options_.value_bytes);
        }
    }
    template<class Network>
    void post(Network& net, size_t slot, WorkId token) {
        const auto& s = slots_[slot];
        const auto& loc = locations_[s.key];
        auto* record = buffer_ + slot * width_;
        if (s.get) net.read_range(loc.node, record, width_, loc.offset, token);
        else net.write(loc.node, record, width_, loc.offset, token);
    }
    void on_completion(size_t slot, const rdma::Completion& event) {
        auto& s = slots_[slot];
        if (s.done || event.peer != locations_[s.key].node ||
            event.kind != (s.get ? rdma::CompletionKind::Read : rdma::CompletionKind::Write))
            throw std::runtime_error("unexpected protected transfer completion");
        if (s.get && !checked_key_) {
            if (std::memcmp(buffer_ + slot * width_, keys_.key(s.key).data(), options_.key_bytes))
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
    static size_t table_base(size_t memory_bytes) {
        if (memory_bytes < scratch || rdma::kv_reserve(memory_bytes) != rdma::kKvReserve)
            throw std::invalid_argument("insufficient registered memory for KV table");
        return memory_bytes - scratch - rdma::kKvReserve;
    }
    struct Location { NodeId node; size_t offset; };
    struct Slot { LockId key; bool get, done; };
    KvOptions options_;
    size_t width_;
    KvKeys keys_;
    std::minstd_rand mix_;
    std::vector<unsigned char> value_;
    std::vector<Location> locations_;
    std::vector<Slot> slots_;
    unsigned char* buffer_;
    bool checked_key_ = false;
};
}
