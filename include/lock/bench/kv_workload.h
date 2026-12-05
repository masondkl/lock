#pragma once
#include "lock/rdma/transport.h"
#include <cstring>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace lock {
inline size_t kv_table_bytes(size_t keys, size_t key_bytes, size_t value_bytes) {
    if (!keys || keys > 10000 || !key_bytes || !value_bytes ||
        key_bytes > (16ULL << 20) / keys || value_bytes > (16ULL << 20) / keys - key_bytes)
        throw std::invalid_argument("KV key/value table must fit in 16 MiB with 1..10000 keys");
    return keys * (key_bytes + value_bytes);
}

// Each key's position is its lock ID and record index on every client.
class KvKeys {
public:
    KvKeys(size_t count, size_t key_bytes) {
        if (!count || count > 100000 || !key_bytes || (key_bytes == 1 && count > 256))
            throw std::invalid_argument("key width cannot represent requested KV keys");
        std::mt19937_64 rng(2026);
        for (size_t i = 0; i < count; ++i) {
            auto& key = keys_.emplace_back(key_bytes, '\0');
            for (char& byte : key) byte = static_cast<char>(rng() & 0xff);
            if (key_bytes > 2) key[key_bytes - 3] = static_cast<char>(i >> 16);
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
