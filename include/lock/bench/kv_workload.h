#pragma once
#include "lock/rdma/transport.h"
#include "lock/config.h"
#include <algorithm>
#include <cstring>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace lock {
struct KvOptions {
    size_t key_bytes = 16;
    size_t value_bytes = 100;
    unsigned get_percent = 50;

    static KvOptions parse(const Options& opt) {
        const auto percent = opt.number("kv-get-percent", 50);
        if (percent > 100) throw std::invalid_argument("kv-get-percent must be 0..100");
        return {opt.number("key-bytes", 16), opt.number("value-bytes", 100),
                static_cast<unsigned>(percent)};
    }

    size_t width(size_t keys, size_t shards, size_t slots = 1) const {
        if (!keys || keys > rdma::kMaxBenchmarkLocks || !shards || !slots || (key_bytes == 2 && keys > 65536) || (key_bytes == 1 && keys > 256))
            throw std::invalid_argument("invalid indexed KV key count, shard count or slots");
        const size_t records = kTwitterLayout ? keys : (keys + shards - 1) / shards;
        const size_t scratch = 16ULL << 20;
        const size_t limit = std::min(scratch / slots, (kTwitterLayout ? rdma::kKvReserve : scratch) / records);
        if (!key_bytes || !value_bytes || key_bytes >= limit || value_bytes > limit - key_bytes)
            throw std::invalid_argument("KV records do not fit registered memory");
        return key_bytes + value_bytes;
    }
};

// Each key's position is its lock ID and record index on every client.
class KvKeys {
public:
    KvKeys(size_t count, size_t key_bytes) {
        if (!count || count > rdma::kMaxBenchmarkLocks || !key_bytes || (key_bytes == 2 && count > 65536) || (key_bytes == 1 && count > 256))
            throw std::invalid_argument("key width cannot represent requested KV keys");
        std::mt19937_64 rng(2026);
        for (size_t i = 0; i < count; ++i) {
            auto& key = keys_.emplace_back(key_bytes, '\0');
            for (char& byte : key) byte = static_cast<char>(rng() & 0xff);
            if (count > 65536) key[key_bytes - 3] = static_cast<char>(i >> 16);
            key.back() = static_cast<char>(i & 0xff);
            if (key_bytes > 1) key[key_bytes - 2] = static_cast<char>(i >> 8);
        }
    }
    const std::string& key(size_t i) const { return keys_.at(i); }
    void initialize_keys(void* table, size_t value_bytes, size_t shard = 0, size_t shards = 1) const {
        auto* record = static_cast<char*>(table);
        if (!shards || shard >= shards) throw std::invalid_argument("invalid KV shard");
        for (size_t i = shard; i < keys_.size(); i += shards) {
            const auto& key = keys_[i];
            std::memcpy(record, key.data(), key.size());
            record += key.size() + value_bytes;
        }
    }
private:
    std::vector<std::string> keys_;
};
} // namespace lock
