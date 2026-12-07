#pragma once
#include "lock/bench/workload.h"
#include "lock/bench/latency_samples.h"
#include "lock/locks/backend.h"
#include "lock/locks/handoff_deadline.h"
#include "lock/rdma/transport.h"
#include "lock/locks/peer_completion.h"
#include <array>
#include <optional>
#include "lock/bench/kv_frontier.h"
#include <chrono>
#include <cstdint>
#include <deque>
#include <random>
#include <unordered_map>
#include <vector>
namespace lock {
struct ClientConfig {
    Backend backend = Backend::Cas;
    NodeId self = 0;
    std::vector<NodeId> replicas;
    size_t lock_count = 1000;
    size_t critical_section_ops = 1; // 0: empty; 1: one completed 8-byte operation
    size_t outstanding = 1;
    size_t workers = 1;
    size_t mu_lanes = 1;
    std::string distribution = "uniform";
    uint64_t seed = 2026;
    uint64_t warmup_seconds = 5;
    uint64_t duration_seconds = 15;
    uint64_t latency_sample_capacity = 0; // auto: 1.5M samples per measurement second
    uint64_t watchdog_seconds = 90;
    bool kv = false;
    KvOptions kv_options;
    bool cas_release_guarded = false;
    bool handoff_peer_read = false;
    bool handoff_gc = false;
    bool batch_release_acks = false;
    HandoffDeadline deadline;
    size_t marker_batch = 1;
    bool leader_only_markers = false;
    bool recovery_trace = false;
    uint64_t handoff_read_percent = 0;
    uint64_t handoff_local_cohort_max = 0;
};
class ClientEngine {
public:
    ClientEngine(rdma::Transport& net, ClientConfig cfg);
    void run();
private:
    // Hardware-free event-order regression tests drive the real client state machine.
    friend struct ClientEngineTestAccess;
    using Clock = std::chrono::steady_clock;
    enum class Phase {
        Idle, LocalWait, WaitGrant, WaitOrder, WaitCas, Reading, Writing,
        EmptyCriticalSection, HoldingCohort, WaitRelease, WaitCasRelease
    };
    enum class Purpose { AcquireCas, DataRead, DataWrite, ReleaseCas, ReleaseWrite, PredecessorRead };
    static constexpr size_t kNoSlot = static_cast<size_t>(-1);
    struct Operation {
        Phase phase = Phase::Idle;
        RequestId request = 0;
        LockId lock = 0;
        uint64_t generation = 0;
        uint64_t deadline_ns = 0;
        bool skipped = false;
        bool retry_lock = false;
        bool leader_retired = false;
        bool ordered = false;
        bool started = false;
        bool read_only = false;
        size_t next_local = kNoSlot;
        RequestId predecessor = 0;
        RequestId successor = 0;
        uint64_t position = 0;
        uint64_t successor_position = 0;
        uint64_t log_slot = 0;
        uint64_t* cas_result = nullptr;
        uint64_t* data_value = nullptr;
        uint64_t* release_zero = nullptr;
        uint64_t* read_result = nullptr;
        // An operation may finish by HANDOFF while a READ is still in flight.
        // Do not recycle this operation or its result buffer until its CQE.
        bool read_pending = false;
        Clock::time_point begun{};
        Clock::time_point acquired{};
    };
    struct Awaited {
        size_t slot;
        uint64_t generation;
        Purpose purpose;
    };
    struct Retired {
        LockId lock = 0;
        uint64_t position = 0;
        RequestId successor = 0;
        uint64_t successor_position = 0;
    };
    struct LocalCohort {
        size_t owner = kNoSlot;
        size_t borrower = kNoSlot;
        size_t head = kNoSlot;
        size_t tail = kNoSlot;
        size_t borrowed = 0;
    };
    // Transport work IDs have 48 payload bits. Reserve bit 47 for the
    // FIFO of signaled inline retirement WRITEs on the leader's base QP.
    static constexpr WorkId kMarkerTokenBase = 1ULL << 47;
    rdma::Transport& net_;
    ClientConfig cfg_;
    std::vector<LockPicker> pickers_;
    std::vector<Operation> ops_;
    std::minstd_rand read_mix_;
    std::optional<FrontierKv> kv_;
    size_t kv_gets_ = 0, kv_sets_ = 0;
    std::vector<LocalCohort> local_cohorts_;
    size_t local_waiting_ = 0;
    size_t protected_reads_ = 0;
    size_t borrowed_reads_ = 0;
    size_t borrowed_pairs_ = 0;
    // Empty sections complete synchronously in the event loop, after the
    // current receive/CQE handler returns. Local handoffs can append more
    // ready slots; the iterative drain prevents recursive release chains.
    std::vector<size_t> empty_sections_;
    std::unordered_map<RequestId, size_t> requests_;
    std::unordered_map<WorkId, Awaited> awaited_;
    std::unordered_map<RequestId, Retired> retired_;
    std::unordered_map<RequestId, Message> early_start_;
    std::unordered_map<RequestId, Message> early_handoff_;
    std::unordered_map<RequestId, Message> early_next_;
    // Inline markers own no payload buffer, but still consume SQ credits.
    // Legacy markers signal each WRITE. Fixed Handoff tracks each replica's signaled tails.
    size_t marker_credit_ = 0;
    uint64_t markers_posted_ = 0, markers_completed_ = 0;
    std::deque<size_t> deferred_marker_slots_;
    struct ReplicaMarkers {
        std::deque<std::pair<uint64_t, RequestId>> pending;
        std::deque<uint64_t> batch_ends;
        uint64_t posted = 0, completed = 0, posts = 0, cqes = 0, dropped = 0;
        size_t queue_peak = 0;
        bool unavailable = false;
        void disable() {
            pending.clear();
            batch_ends.clear();
            completed = posted;
            unavailable = true;
        }
    };
    std::vector<ReplicaMarkers> replica_markers_;
    std::array<size_t, 256> handoffs_pending_{};
    static constexpr WorkId kHandoffSend = kMarkerTokenBase - 1;
    NodeId replacement_ = 0;
    std::array<uint64_t, 8> recovery_prefix_{};
    std::array<bool, 8> recovery_ready_{};
    size_t recovery_lanes_ready_ = 0;
    NodeId leader() const { return replacement_ ? replacement_ : cfg_.replicas.front(); }
    bool markers_drained() const;
    bool marker_backpressure() const;
    void queue_replica_marker(uint64_t slot, RequestId request);
    void post_replica_markers();
    bool handle_fixed_control(const rdma::Completion& event);
    void abandon_waiter(size_t slot);
    void send_to_leader(const Message& message, size_t lane = 0);
    uint64_t marker_stalls_ = 0;
    Clock::time_point last_old_completion_{};
    uint64_t promotion_gap_ns_ = 0;
    static constexpr uint64_t kTraceBucketNs = 10'000'000;
    uint64_t measurement_start_unix_ns_ = 0;
    std::vector<uint64_t> trace_buckets_;
    size_t skipped_ = 0, abandoned_ = 0, fallback_ = 0, completed_after_promotion_ = 0;
    uint64_t handoffs_sent_ = 0;
    uint64_t handoffs_received_ = 0;
    uint64_t late_next_ = 0;
    uint64_t gc_next_reclaimed_ = 0, gc_ack_records_ = 0, gc_ack_messages_ = 0;
    // Stop admitting new work if notification delivery is stalled.
    static constexpr size_t kGcRetainedLimit = 4096;
    PeerReadReceipts read_receipts_;
    std::array<size_t, 256> peer_reads_{};
    size_t reads_inflight_ = 0;
    uint64_t activation_by_read_ = 0, activation_by_handoff_ = 0;
    uint64_t read_attempts_ = 0, local_probes_ = 0;
    uint64_t read_misses_ = 0, read_skipped_ = 0;
    uint64_t redundant_handoffs_ = 0;
    NodeId stop_sent_ = 0;
    bool server_stopped_ = false;
    std::array<uint64_t, 8> completed_per_lane_after_promotion_{};
    uint64_t next_sequence_ = 1;
    uint64_t next_work_ = 1;
    Clock::time_point measurement_begin_{}, measurement_end_{};
    size_t completed_ = 0;
    LatencySamples latency_samples_;
    WorkId track(size_t slot, Purpose purpose);
    void submit(size_t slot);
    void submit_remote(size_t slot);
    void enqueue_local(size_t slot);
    size_t pop_local(LocalCohort& cohort);
    void try_start_local_owner(size_t slot);
    void clear_local_owner(size_t slot);
    bool try_borrow(size_t owner_slot, LocalCohort& cohort);
    size_t cohort_owner_to_release(size_t slot);
    void post_cas(size_t slot);
    void begin_critical_section(size_t slot);
    void finish_empty_sections();
    void release(size_t slot);
    void complete(size_t slot);
    void handle_order(const rdma::Completion& event);
    void try_predecessor_read(size_t slot);
    void observe_predecessor(size_t slot, uint64_t value);
    void activate(size_t slot);
    void handle_activation(const rdma::Completion& event);
    void handle_next(const rdma::Completion& event);
    void deliver_handoff(RequestId predecessor, const Retired& record);
    void publish_retirement(size_t slot);
    void handle(const rdma::Completion& c);
    void print_result();
};
} // namespace lock
