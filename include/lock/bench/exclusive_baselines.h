#pragma once

#include "lock/rdma/transport.h"

#include <algorithm>
#include <bit>
#include <random>
#include <chrono>
#include <span>
#include <stdexcept>
#include <vector>

namespace lock::exclusive {

enum class Protocol { DecLock = 1, ShiftLock = 2 };

using Clock = std::chrono::steady_clock;
constexpr unsigned kWorkerBits = 8;
constexpr size_t kMaxWorkers = size_t{1} << kWorkerBits;

// CQL uses a single FAA word: a 40-bit queue head and a 24-bit occupancy.
// Each 8-byte ring slot holds a 40-bit ticket and a 24-bit client route.
constexpr unsigned kRouteBits = 24;
constexpr uint64_t kRouteMask = (uint64_t{1} << kRouteBits) - 1;
constexpr uint64_t kTicketLimit = uint64_t{1} << (64 - kRouteBits);
constexpr uint64_t kWorkerMask = kMaxWorkers - 1;

struct Layout {
    Protocol protocol;
    size_t ring;
    bool full_ring_prefetch;

    Layout(Protocol selected, size_t max_pending, bool full_ring = false)
        : protocol(selected), ring(0), full_ring_prefetch(full_ring) {
        if (!max_pending || max_pending > 254 * kMaxWorkers)
            throw std::invalid_argument("invalid number of benchmark workers");
        if (protocol == Protocol::DecLock) ring = std::bit_ceil(max_pending);
    }

    size_t release_read_words() const {
        if (protocol == Protocol::ShiftLock) return 0;
        return full_ring_prefetch ? ring : 1;
    }
    size_t scratch_words() const { return 1 + release_read_words(); }
    size_t bytes_per_lock() const { return (1 + ring) * sizeof(uint64_t); }
    size_t header(LockId id) const { return rdma::kLogOffset + id * bytes_per_lock(); }
    size_t index(uint64_t ticket) const { return ticket & (ring - 1); }
    size_t entry(LockId id, uint64_t ticket) const {
        return header(id) + (1 + index(ticket)) * sizeof(uint64_t);
    }
};

struct Counters {
    uint64_t faa = 0, cas = 0, reads = 0, writes = 0;
    uint64_t read_bytes = 0;
    uint64_t enqueue_retries = 0, clear_misses = 0, refetches = 0;
    uint64_t peer_sends = 0, local_notifications = 0;
};

struct Finished {
    size_t worker;
    Clock::time_point submitted, acquired, released;
};

template<Protocol protocol, class Network = rdma::Transport>
class Client {
public:
    Client(Network& net, NodeId memory, size_t workers, Layout layout,
           uint32_t retry_base_ns = 0, uint64_t seed = 1)
        : net_(net), self_(net.self()), memory_(memory), layout_(layout),
          scratch_words_(layout.scratch_words()), workers_(workers),
          retry_base_ns_(retry_base_ns), rng_(seed ^ (uint64_t{self_} << 16)) {
        if (!workers || workers > kMaxWorkers || layout.protocol != protocol)
            throw std::invalid_argument("invalid exclusive benchmark client layout");
        scratch_ = static_cast<uint64_t*>(
            net_.allocate(workers * scratch_words_ * sizeof(uint64_t), 64));
        finished_.reserve(workers);
        local_messages_.reserve(2 * workers);
        if (retry_base_ns_) retries_.reserve(workers);
    }

    void submit(size_t slot, LockId lock, Clock::time_point now) {
        auto& w = workers_[slot];
        if (w.phase != Phase::Idle) throw std::logic_error("worker already has a request");
        w.lock = lock;
        w.offset = layout_.header(lock);
        w.submitted = now;
        ++active_;

        if constexpr (protocol == Protocol::DecLock) {
            w.phase = Phase::CqlEnqueue;
            w.grant_seen = false;
            ++counters_.faa;
            net_.fetch_add(memory_, result(slot), w.offset, 1, work_id(slot));
        } else {
            w.request = make_request_id(self_, (++w.generation << kWorkerBits) | slot);
            w.successor = 0;
            w.expected = 0;
            w.retry_step = 0;
            w.phase = Phase::ShiftEnqueue;
            shift_enqueue(slot);
        }
    }

    void handle(const rdma::Completion& event) {
        using rdma::CompletionKind;
        if (event.kind == CompletionKind::Send) return;
        if (event.kind == CompletionKind::Receive) {
            receive(event.peer, event.message);
            return;
        }
        if (event.peer != memory_ || !event.work_id || event.work_id > workers_.size())
            throw std::runtime_error("unexpected lock work completion");

        const size_t slot = static_cast<size_t>(event.work_id - 1);
        if constexpr (protocol == Protocol::DecLock)
            cql_completion(slot, event.kind);
        else
            shift_completion(slot, event.kind);
    }

    // Process local notifications after the CQ batch. This avoids reentrant
    // handoff chains and uses the same handlers as the remote path.
    void drain_local() {
        for (size_t i = 0; i < local_messages_.size(); ++i) {
            const Message m = local_messages_[i];
            receive(self_, m);
        }
        local_messages_.clear();
    }

    void progress_retries() {
        if constexpr (protocol == Protocol::ShiftLock) {
            if (!retries_.empty()) progress_retries(Clock::now());
        }
    }

    void progress_retries(Clock::time_point now) {
        while (!retries_.empty() && retries_.front().when <= now) {
            std::pop_heap(retries_.begin(), retries_.end(), later_retry);
            const auto slot = retries_.back().slot;
            retries_.pop_back();
            shift_enqueue(slot);
        }
    }

    std::span<const Finished> finished() const { return finished_; }
    void clear_finished() { finished_.clear(); }
    size_t active() const { return active_; }
    const Counters& counters() const { return counters_; }

private:
    enum class Phase {
        Idle, CqlEnqueue, CqlPublish, CqlWaitGrant, CqlDequeue, CqlRefetch,
        ShiftEnqueue, ShiftWaitGrant, ShiftClear, ShiftWaitSuccessor
    };
    struct Worker {
        Phase phase = Phase::Idle;
        LockId lock = 0;
        size_t offset = 0;
        Clock::time_point submitted{}, acquired{};
        uint64_t ticket = 0;
        uint64_t next_ticket = 0;
        bool grant_seen = false;
        uint64_t generation = 0;
        uint64_t expected = 0;
        unsigned retry_step = 0;
        RequestId request = 0, successor = 0;
    };

    struct Retry {
        Clock::time_point when;
        size_t slot;
    };

    static bool later_retry(const Retry& lhs, const Retry& rhs) {
        return lhs.when > rhs.when;
    }

    static WorkId work_id(size_t slot) { return slot + 1; }
    uint64_t* result(size_t slot) { return scratch_ + slot * scratch_words_; }

    void finish(size_t slot) {
        auto& w = workers_[slot];
        finished_.push_back({slot, w.submitted, w.acquired, Clock::now()});
        w.phase = Phase::Idle;
        --active_;
    }

    void send_to(NodeId dest, const Message& m) {
        if (dest == self_) {
            local_messages_.push_back(m);
            ++counters_.local_notifications;
        } else {
            net_.send(dest, m, 0, false);
            ++counters_.peer_sends;
        }
    }

    void release(size_t slot) {
        auto& w = workers_[slot];
        w.acquired = Clock::now();

        if constexpr (protocol == Protocol::DecLock) {
            w.phase = Phase::CqlDequeue;
            ++counters_.faa;
            ++counters_.reads;
            // Adding 2^24-1 decrements nonzero occupancy and advances the head.
            // An exclusive holder knows its own ticket, so the next slot
            // is known before the FAA. Keep the whole ring for A/B runs.
            const auto words = scratch_words_ - 1;
            const auto read_offset = layout_.full_ring_prefetch
                ? w.offset + sizeof(uint64_t) : layout_.entry(w.lock, w.ticket + 1);
            counters_.read_bytes += words * sizeof(uint64_t);
            net_.fetch_add_read(memory_, result(slot), w.offset, kRouteMask,
                                {result(slot) + 1, words}, read_offset, work_id(slot));
        } else if (w.successor) {
            shift_grant(slot);
        } else {
            w.phase = Phase::ShiftClear;
            ++counters_.cas;
            net_.compare_swap(memory_, result(slot), w.offset, w.request, 0, work_id(slot));
        }
    }

    void cql_completion(size_t slot, rdma::CompletionKind kind) {
        using rdma::CompletionKind;
        auto& w = workers_[slot];
        switch (w.phase) {
        case Phase::CqlEnqueue: {
            if (kind != CompletionKind::FetchAdd) break;
            const uint64_t old = *result(slot);
            const uint64_t pending = old & kRouteMask;
            const uint64_t head = old >> kRouteBits;
            if (pending >= layout_.ring || head + pending >= kTicketLimit - 1)
                throw std::runtime_error("CQL ring or ticket overflow");
            w.ticket = head + pending;
            if (!pending) {
                release(slot);
                return;
            }
            w.phase = Phase::CqlPublish;
            ++counters_.writes;
            const uint64_t entry = (w.ticket << kRouteBits) |
                                   (static_cast<uint64_t>(self_) << kWorkerBits) | slot;
            net_.write_inline(memory_, entry, layout_.entry(w.lock, w.ticket),
                              work_id(slot));
            return;
        }
        case Phase::CqlPublish:
            if (kind != CompletionKind::Write) break;
            if (w.grant_seen) release(slot);
            else w.phase = Phase::CqlWaitGrant;
            return;
        case Phase::CqlDequeue: {
            if (kind != CompletionKind::Read) break;
            const uint64_t old = *result(slot);
            const uint64_t pending = old & kRouteMask;
            if (!pending || (old >> kRouteBits) != w.ticket)
                throw std::runtime_error("CQL release did not match queue head");
            if (pending == 1) finish(slot);
            else {
                w.next_ticket = w.ticket + 1;
                const auto index = layout_.full_ring_prefetch ? layout_.index(w.next_ticket) : 0;
                cql_grant_or_refetch(slot, result(slot)[1 + index]);
            }
            return;
        }
        case Phase::CqlRefetch:
            if (kind != CompletionKind::Read) break;
            cql_grant_or_refetch(slot, *result(slot));
            return;
        default:
            break;
        }
        throw std::runtime_error("unexpected CQL completion");
    }

    void cql_grant_or_refetch(size_t slot, uint64_t entry) {
        auto& w = workers_[slot];
        const NodeId dest = static_cast<NodeId>((entry & kRouteMask) >> kWorkerBits);
        if ((entry >> kRouteBits) == w.next_ticket && dest) {
            Message grant = message(Kind::Handoff, self_, w.lock,
                                    work_id(entry & kWorkerMask));
            grant.position = w.next_ticket;
            send_to(dest, grant);
            finish(slot);
        } else {
            w.phase = Phase::CqlRefetch;
            ++counters_.reads;
            ++counters_.refetches;
            counters_.read_bytes += sizeof(uint64_t);
            net_.read_word(memory_, result(slot), layout_.entry(w.lock, w.next_ticket),
                           work_id(slot));
        }
    }

    void shift_enqueue(size_t slot) {
        const auto& w = workers_[slot];
        ++counters_.cas;
        net_.compare_swap(memory_, result(slot), w.offset, w.expected, w.request, work_id(slot));
    }

    void schedule_retry(size_t slot) {
        if (!retry_base_ns_) {
            shift_enqueue(slot);
            return;
        }
        auto& w = workers_[slot];
        const uint64_t window = uint64_t{retry_base_ns_} << w.retry_step;
        w.retry_step = std::min(w.retry_step + 1, 4u);
        // Wait between half and all of the current window; cap at 16x.
        const auto delay = std::chrono::nanoseconds(window - rng_() % (1 + window / 2));
        retries_.push_back({Clock::now() + delay, slot});
        std::push_heap(retries_.begin(), retries_.end(), later_retry);
    }

    void shift_completion(size_t slot, rdma::CompletionKind kind) {
        auto& w = workers_[slot];
        if (kind != rdma::CompletionKind::CompareSwap)
            throw std::runtime_error("unexpected ShiftLock completion");
        const uint64_t old = *result(slot);
        if (w.phase == Phase::ShiftEnqueue) {
            if (old != w.expected) {
                w.expected = old;
                ++counters_.enqueue_retries;
                schedule_retry(slot);
            } else if (!old) {
                release(slot);
            } else {
                w.phase = Phase::ShiftWaitGrant;
                Message next = message(Kind::Next, self_, w.lock, old);
                next.other = w.request;
                send_to(request_node(old), next);
            }
        } else if (w.phase == Phase::ShiftClear) {
            if (old == w.request) {
                if (w.successor) throw std::runtime_error("cleared a tail with a successor");
                finish(slot);
            } else {
                ++counters_.clear_misses;
                if (w.successor) shift_grant(slot);
                else w.phase = Phase::ShiftWaitSuccessor;
            }
        } else {
            throw std::runtime_error("unexpected ShiftLock CAS completion");
        }
    }

    void shift_grant(size_t slot) {
        const auto& w = workers_[slot];
        Message grant = message(Kind::Handoff, self_, w.lock, w.successor);
        grant.other = w.request;
        send_to(request_node(w.successor), grant);
        finish(slot);
    }

    void receive(NodeId peer, const Message& msg) {
        if (msg.sender != peer || !msg.request)
            throw std::runtime_error("invalid lock notification sender or request");
        const Kind kind = message_kind(msg);
        if constexpr (protocol == Protocol::DecLock) {
            if (kind != Kind::Handoff || msg.request > workers_.size())
                throw std::runtime_error("invalid CQL grant");
            const size_t slot = static_cast<size_t>(msg.request - 1);
            auto& w = workers_[slot];
            if (w.lock != msg.lock_id || w.ticket != msg.position || w.grant_seen)
                throw std::runtime_error("CQL grant does not name the current request");
            if (w.phase == Phase::CqlPublish) w.grant_seen = true;
            else if (w.phase == Phase::CqlWaitGrant) release(slot);
            else throw std::runtime_error("CQL worker is not awaiting a grant");
        } else {
            const size_t slot = msg.request & kWorkerMask;
            if (slot >= workers_.size() || !msg.other || request_node(msg.other) != peer)
                throw std::runtime_error("invalid ShiftLock notification");
            auto& w = workers_[slot];
            if (w.request != msg.request || w.lock != msg.lock_id)
                throw std::runtime_error("ShiftLock notification does not name the current request");

            if (kind == Kind::Next && !w.successor &&
                (w.phase == Phase::ShiftEnqueue || w.phase == Phase::ShiftWaitGrant ||
                 w.phase == Phase::ShiftClear || w.phase == Phase::ShiftWaitSuccessor)) {
                w.successor = msg.other;
                if (w.phase == Phase::ShiftWaitSuccessor) shift_grant(slot);
            } else if (kind == Kind::Handoff && w.phase == Phase::ShiftWaitGrant &&
                       w.expected == msg.other) {
                release(slot);
            } else {
                throw std::runtime_error("unexpected ShiftLock notification");
            }
        }
    }

    Network& net_;
    NodeId self_, memory_;
    Layout layout_;
    size_t scratch_words_;
    std::vector<Worker> workers_;
    uint32_t retry_base_ns_;
    std::minstd_rand rng_;
    std::vector<Retry> retries_;
    uint64_t* scratch_ = nullptr;
    size_t active_ = 0;
    Counters counters_;
    std::vector<Finished> finished_;
    std::vector<Message> local_messages_;
};

} // namespace lock::exclusive
