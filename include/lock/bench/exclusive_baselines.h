#pragma once

#include "lock/locks/backend.h"
#include "lock/rdma/transport.h"

#include <bit>
#include <functional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace lock::exclusive {

constexpr unsigned kWorkerBits = 8;
constexpr size_t kMaxWorkers = size_t{1} << kWorkerBits;
constexpr unsigned kMaxLocalCohort = 16;

// CQL uses a single FAA word: a 40-bit queue head and a 24-bit occupancy.
// Each 8-byte ring slot holds a 40-bit ticket and a 24-bit client route.
constexpr unsigned kRouteBits = 24;
constexpr uint64_t kRouteMask = (uint64_t{1} << kRouteBits) - 1;
constexpr uint64_t kTicketLimit = uint64_t{1} << (64 - kRouteBits);
constexpr uint64_t kWorkerMask = kMaxWorkers - 1;

struct Layout {
    Backend protocol;
    size_t ring;

    Layout(Backend selected, size_t max_pending)
        : protocol(selected), ring(0) {
        if (!max_pending || max_pending > 254 * kMaxWorkers)
            throw std::invalid_argument("invalid number of benchmark workers");
        if (protocol == Backend::DecLock) ring = std::bit_ceil(max_pending);
    }

    size_t scratch_words() const { return protocol == Backend::DecLock ? 2 : 1; }
    size_t bytes_per_lock() const { return (1 + ring) * sizeof(uint64_t); }
    size_t header(LockId id) const { return rdma::kLogOffset + id * bytes_per_lock(); }
    size_t index(uint64_t ticket) const { return ticket & (ring - 1); }
    size_t entry(LockId id, uint64_t ticket) const {
        return header(id) + (1 + index(ticket)) * sizeof(uint64_t);
    }
};

class Client {
public:
    Client(rdma::Transport& net, size_t workers, Layout layout,
           std::function<void(size_t)> on_acquire, std::function<void(size_t)> on_release,
           size_t lock_count, size_t local_cohort_max)
        : net_(net), self_(net.self()), layout_(layout), workers_(workers),
          on_acquire_(std::move(on_acquire)), on_release_(std::move(on_release)),
          local_cohort_max_(local_cohort_max) {
        if (!workers || workers > kMaxWorkers)
            throw std::invalid_argument("invalid exclusive benchmark client layout");
        if (!local_cohort_max || local_cohort_max > kMaxLocalCohort ||
            (local_cohort_max > 1 && (layout.protocol != Backend::DecLock || !lock_count)))
            throw std::invalid_argument("invalid DecLock local cohort setting");
        if (local_cohort_max > 1) local_queues_.resize(lock_count);
        scratch_ = static_cast<uint64_t*>(
            net_.allocate(workers * layout_.scratch_words() * sizeof(uint64_t), 64));
        local_messages_.reserve(2 * workers);
    }

    uint64_t local_pairs_total() const { return local_pairs_total_; }
    uint64_t remote_pairs_total() const { return remote_pairs_total_; }

    void submit(size_t slot, LockId lock, NodeId memory) {
        auto& w = workers_[slot];
        if (w.phase != Phase::Idle) throw std::logic_error("worker already has a request");
        w.lock = lock;
        w.memory = memory;
        w.offset = layout_.header(lock);

        if (layout_.protocol == Backend::DecLock) {
            if (!local_queues_.empty()) {
                auto& queue = local_queues_.at(lock);
                if (queue.owner != kNoSlot) {
                    w.phase = Phase::LocalWait;
                    if (queue.tail == kNoSlot) queue.head = slot;
                    else workers_[queue.tail].next_local = slot;
                    queue.tail = slot;
                    return;
                }
                queue.owner = slot;
            }
            start_cql(slot);
        } else {
            w.request = make_request_id(self_, (++w.generation << kWorkerBits) | slot);
            w.successor = 0;
            w.expected = 0;
            w.phase = Phase::ShiftEnqueue;
            net_.compare_swap(w.memory, result(slot), w.offset, 0, w.request, work_id(slot));
        }
    }

    // The workload calls release after its protected transfer completes.
    void release(size_t slot) {
        auto& w = workers_[slot];
        if (w.phase != Phase::Held) throw std::logic_error("release without ownership");

        if (layout_.protocol == Backend::DecLock) {
            if (!local_queues_.empty()) {
                const size_t owner = local_queues_[w.lock].owner;
                const auto next = std::exchange(w.next_local, kNoSlot);
                if (slot != owner) {
                    ++local_pairs_total_;
                    w.phase = Phase::Idle;
                    on_release_(slot);
                }
                if (next != kNoSlot) {
                    workers_[next].phase = Phase::Held;
                    on_acquire_(next);
                    return;
                }
                slot = owner;
            }
            auto& owner = workers_[slot];
            owner.phase = Phase::CqlDequeue;
            // The representative keeps its ticket until the last data completion.
            net_.fetch_add_read(owner.memory, result(slot), owner.offset, kRouteMask,
                                {result(slot) + 1, 1}, layout_.entry(owner.lock, owner.ticket + 1),
                                work_id(slot));
        } else if (w.successor) {
            shift_grant(slot);
        } else {
            w.phase = Phase::ShiftClear;
            net_.compare_swap(w.memory, result(slot), w.offset, w.request, 0, work_id(slot));
        }
    }

    void handle(const rdma::Completion& event) {
        using rdma::CompletionKind;
        if (event.kind == CompletionKind::Send) return;
        if (event.kind == CompletionKind::Receive) {
            receive(event.peer, event.message);
            return;
        }
        if (!event.work_id || event.work_id > workers_.size() ||
            event.peer != workers_[event.work_id - 1].memory)
            throw std::runtime_error("unexpected lock work completion");

        const size_t slot = static_cast<size_t>(event.work_id - 1);
        if (layout_.protocol == Backend::DecLock)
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

private:
    enum class Phase {
        Idle, Held, LocalWait, CqlEnqueue, CqlPublish, CqlWaitGrant, CqlDequeue, CqlRefetch,
        ShiftEnqueue, ShiftWaitGrant, ShiftClear, ShiftWaitSuccessor
    };
    static constexpr uint16_t kNoSlot = kMaxWorkers;
    struct LocalQueue {
        uint16_t owner = kNoSlot;
        uint16_t head = kNoSlot;
        uint16_t tail = kNoSlot;
    };
    struct Worker {
        uint16_t next_local = kNoSlot;
        Phase phase = Phase::Idle;
        LockId lock = 0;
        NodeId memory = 0;
        size_t offset = 0;
        uint64_t ticket = 0;
        uint64_t next_ticket = 0;
        bool grant_seen = false;
        uint64_t generation = 0;
        uint64_t expected = 0;
        RequestId request = 0, successor = 0;
    };

    static WorkId work_id(size_t slot) { return slot + 1; }
    uint64_t* result(size_t slot) { return scratch_ + slot * layout_.scratch_words(); }

    void start_cql(size_t slot) {
        auto& w = workers_[slot];
        w.phase = Phase::CqlEnqueue;
        w.grant_seen = false;
        net_.fetch_add(w.memory, result(slot), w.offset, 1, work_id(slot));
    }

    uint16_t pop_local(LocalQueue& queue) {
        const auto slot = queue.head;
        if (slot != kNoSlot) {
            auto& w = workers_[slot];
            queue.head = w.next_local;
            if (queue.head == kNoSlot) queue.tail = kNoSlot;
            w.next_local = kNoSlot;
        }
        return slot;
    }

    void finish(size_t slot) {
        auto& w = workers_[slot];
        w.phase = Phase::Idle;
        on_release_(slot);
        if (layout_.protocol == Backend::DecLock) {
            ++remote_pairs_total_;
            if (!local_queues_.empty()) {
                auto& queue = local_queues_[w.lock];
                queue.owner = pop_local(queue);
                if (queue.owner != kNoSlot) start_cql(queue.owner);
            }
        }
    }

    void send_to(NodeId dest, const Message& m) {
        if (dest == self_) {
            local_messages_.push_back(m);
        } else {
            net_.send(dest, m, 0, false);
        }
    }

    void acquired(size_t slot) {
        if (!local_queues_.empty()) {
            auto& queue = local_queues_[workers_[slot].lock];
            // Seal the bounded FIFO prefix at grant, as in the upstream empty-section
            // benchmark. Here each member must finish its own transfer before the next.
            size_t previous = slot;
            for (size_t served = 1; served < local_cohort_max_ && queue.head != kNoSlot; ++served) {
                const auto next = pop_local(queue);
                workers_[previous].next_local = next;
                previous = next;
            }
        }
        workers_[slot].phase = Phase::Held;
        on_acquire_(slot);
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
                acquired(slot);
                return;
            }
            w.phase = Phase::CqlPublish;
            const uint64_t entry = (w.ticket << kRouteBits) |
                                   (static_cast<uint64_t>(self_) << kWorkerBits) | slot;
            net_.write_inline(w.memory, entry, layout_.entry(w.lock, w.ticket),
                              work_id(slot));
            return;
        }
        case Phase::CqlPublish:
            if (kind != CompletionKind::Write) break;
            if (w.grant_seen) acquired(slot);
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
                cql_grant_or_refetch(slot, result(slot)[1]);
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
            net_.read_word(w.memory, result(slot), layout_.entry(w.lock, w.next_ticket),
                           work_id(slot));
        }
    }

    void shift_completion(size_t slot, rdma::CompletionKind kind) {
        auto& w = workers_[slot];
        if (kind != rdma::CompletionKind::CompareSwap)
            throw std::runtime_error("unexpected ShiftLock completion");
        const uint64_t old = *result(slot);
        if (w.phase == Phase::ShiftEnqueue) {
            if (old != w.expected) {
                w.expected = old;
                net_.compare_swap(w.memory, result(slot), w.offset, old, w.request, work_id(slot));
            } else if (!old) {
                acquired(slot);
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
        if (layout_.protocol == Backend::DecLock) {
            if (kind != Kind::Handoff || msg.request > workers_.size())
                throw std::runtime_error("invalid CQL grant");
            const size_t slot = static_cast<size_t>(msg.request - 1);
            auto& w = workers_[slot];
            if (w.lock != msg.lock_id || w.ticket != msg.position || w.grant_seen)
                throw std::runtime_error("CQL grant does not name the current request");
            if (w.phase == Phase::CqlPublish) w.grant_seen = true;
            else if (w.phase == Phase::CqlWaitGrant) acquired(slot);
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
                 w.phase == Phase::Held || w.phase == Phase::ShiftClear ||
                 w.phase == Phase::ShiftWaitSuccessor)) {
                w.successor = msg.other;
                if (w.phase == Phase::ShiftWaitSuccessor) shift_grant(slot);
            } else if (kind == Kind::Handoff && w.phase == Phase::ShiftWaitGrant &&
                       w.expected == msg.other) {
                acquired(slot);
            } else {
                throw std::runtime_error("unexpected ShiftLock notification");
            }
        }
    }

    rdma::Transport& net_;
    NodeId self_;
    Layout layout_;
    std::vector<Worker> workers_;
    uint64_t* scratch_ = nullptr;
    std::function<void(size_t)> on_acquire_, on_release_;
    std::vector<Message> local_messages_;
    size_t local_cohort_max_;
    std::vector<LocalQueue> local_queues_;
    uint64_t local_pairs_total_ = 0, remote_pairs_total_ = 0;
};

} // namespace lock::exclusive
