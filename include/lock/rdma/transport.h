#pragma once
#include "lock/types.h"
#include <stdexcept>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <span>
#include <vector>

namespace lock::rdma {
constexpr size_t kKvReserve = kTwitterLayout ? 1ULL << 30 : 0;
constexpr size_t kMaxBenchmarkLocks = kTwitterLayout ? 100'000 : 10'000;
constexpr size_t kv_reserve(size_t memory_bytes) {
    return memory_bytes > kKvReserve + (64ULL << 20) ? kKvReserve : 0;
}
constexpr size_t kFlagOffset = 0x10000;
constexpr size_t kDataOffset = kTwitterLayout ? 0x100000 : 0x20000;
constexpr size_t kReceiveOffset = kTwitterLayout ? 0x200000 : 0x40000;
constexpr size_t kLogOffset = kTwitterLayout ? 0x300000 : 0x100000;
constexpr size_t kScratchOffset = 64ULL * 1024 * 1024;
constexpr size_t kDefaultMemoryBytes = 128ULL * 1024 * 1024;

struct Peer {
    NodeId id;
    std::string ip;
};
enum class CompletionKind { Receive, Send, Write, CompareSwap, Read, PeerFailed, FetchAdd };
struct Completion {
    CompletionKind kind;
    NodeId peer;
    WorkId work_id = 0;
    size_t lane = 0; // receive QP lane; zero for the standard channel
    Message message{};
};
struct PeerUnavailable : std::runtime_error {
    using std::runtime_error::runtime_error;
};
struct InlineWordWrite {
    size_t offset;
    uint64_t value;
};
inline constexpr size_t kMaxInlineWordBatch = 16;
inline constexpr size_t kInlineWriteBytes = 128;
inline constexpr size_t kSendQueueDepth = 1024;
inline constexpr size_t kMaxPublicationPayloadWrites = 3;

struct Config {
    NodeId self = 0;
    std::vector<Peer> peers;
    uint16_t tcp_port = 18515;
    uint8_t ib_port = 1;
    std::string device;
    size_t memory_bytes = kDefaultMemoryBytes;
    uint32_t receive_depth = 128;
    // Read/atomic limits on client-to-memory RC queue pairs.
    std::vector<NodeId> atomic_memory_nodes;
    uint8_t read_atomic_depth = 1;
    bool verify_depth = false;
    // Leader-only Mu configuration: these peer QPs get a dedicated
    // replication CQ, separate from the client-communication CQ.
    std::vector<NodeId> replication_peers;
    // Replica-to-replica links have this many separate QPs/CQs. Non-replica
    // peers retain one QP and the standard bootstrap protocol.
    size_t replication_lanes = 1;
    // Only leader<->client peers use the additional bidirectional lane QPs.
    // On the leader each lane has its own CQ; clients can poll a shared CQ.
    // Client-to-client HANDOFF and replica data WRITEs retain lane zero.
    std::vector<NodeId> client_lane_peers;
    bool recover_disconnects = false; // fixed-deadline prototype, one QP per peer
    size_t communication_batch = 64; // leader receive repost batch, 1..64
};

std::vector<Peer> parse_peers(const std::string& spec);

class Transport {
public:
    explicit Transport(Config config);
    ~Transport();
    Transport(const Transport&) = delete;
    Transport& operator=(const Transport&) = delete;

    // All peers must enter connect() during startup. No connection in the measured path.
    void connect();
    // Unsignaled SEND/WRITE requests are periodically signaled to retire QP WRs.
    // WRITE returns whether a CQE was requested; the caller must only track those.
    void send(NodeId peer, const Message& m, WorkId work_id = 0,
              bool signal = true, size_t lane = 0);
    bool write(NodeId peer, const void* local, size_t length,
               size_t remote_offset, WorkId work_id, bool signal = true);
    // The eight-byte source is copied inline by the NIC at posting time;
    // it does not need a registered backing allocation.
    bool write_inline(NodeId peer, uint64_t value, size_t remote_offset,
                      WorkId work_id, bool signal = true,
                      size_t lane = 0);
    // Write scattered inline words on the base QP and signal only the tail.
    void write_inline_word_batch(NodeId peer, std::span<const InlineWordWrite> words,
                                 WorkId end);
    // A contiguous inline WRITE, always signaled. Up to 16 compact words.
    void write_inline_words(NodeId peer, std::span<const uint64_t> words,
                            size_t remote_offset, WorkId end, size_t lane);
    // Linked SEND WRs for one client QP, with only the tail signaled.
    // The caller owns SQ credits; end identifies the completed prefix.
    void send_batch(NodeId peer, std::span<const Message> messages,
                    WorkId end, size_t lane);
    // A signaled, eight-byte peer READ into registered, aligned storage.
    bool peer_failed(NodeId peer) const;
    bool replication_peer_failed(NodeId peer, size_t lane) const;
    // Owned by the worker for this lane. Quarantine stops posts and credit reuse.
    void quarantine_replication_lane(NodeId peer, size_t lane);
    // At takeover, before starting any workers, close all of the old leader's QPs.
    void fence_peer(NodeId peer);
    void read_range(NodeId peer, void* result, size_t bytes,
                    size_t remote_offset, WorkId work_id);
    void write_published_records(NodeId peer, std::span<const std::byte> records,
                                 size_t offset, size_t frontier_offset, WorkId end, size_t lane);
    void read_word(NodeId peer, uint64_t* result, size_t remote_offset,
                   WorkId work_id);
    void compare_swap(NodeId peer, uint64_t* result, size_t remote_offset,
                      uint64_t expected, uint64_t desired, WorkId work_id);
    void fetch_add(NodeId peer, uint64_t* result, size_t remote_offset,
                   uint64_t increment, WorkId work_id);
    // Post both WRs together. The signaled READ retires the FAA and the
    // speculative read; the caller must validate the prefetched contents.
    void fetch_add_read(NodeId peer, uint64_t* result, size_t remote_offset,
                        uint64_t increment, std::span<uint64_t> prefetched,
                        size_t read_offset, WorkId work_id);
    // Reuse the caller's completion storage on the hot path.
    void poll_into(std::vector<Completion>& out, int batch = 64);
    void poll_replication_into(std::vector<Completion>& out, int batch = 64,
                               size_t lane = 0);
    // Each leader communication worker exclusively polls its own lane CQ.
    void poll_communication_into(std::vector<Completion>& out, int batch = 64,
                                 size_t lane = 0);
    std::vector<Completion> poll(int batch = 64);

    // Offset-addressed memory is registered for LOCAL_WRITE and remote access.
    void* at(size_t offset, size_t length);
    const void* at(size_t offset, size_t length) const;
    void* allocate(size_t length, size_t alignment = 64);
    size_t memory_bytes() const;
    size_t remote_memory_bytes(NodeId peer) const;
    NodeId self() const;
private:
    enum class PollGroup { Default, Replication, Communication };
    void poll_on_cq(std::vector<Completion>& out, int batch,
                    PollGroup group, size_t lane);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lock::rdma
