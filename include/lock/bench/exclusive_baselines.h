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
           std::function<void(size_t)> on_acquire, std::function<void(size_t)> on_release)
        : net_(net), self_(net.self()), layout_(layout), workers_(workers),
          on_acquire_(std::move(on_acquire)), on_release_(std::move(on_release)) {
        if (!workers || workers > kMaxWorkers)
            throw std::invalid_argument("invalid exclusive benchmark client layout");
        scratch_ = static_cast<uint64_t*>(
            net_.allocate(workers * layout_.bytes_per_lock(), 64));
        local_messages_.reserve(2 * workers);
    }

    void submit(size_t slot, LockId lock, NodeId memory) {
        auto& w = workers_[slot];
        if (w.phase != Phase::Idle) throw std::logic_error("worker already has a request");
        w.lock = lock;
        w.memory = memory;
        w.offset = layout_.header(lock);

        if (layout_.protocol == Backend::DecLock) {
            w.phase = Phase::CqlEnqueue;
            w.grant_seen = false;
            net_.fetch_add(w.memory, result(slot), w.offset, 1, work_id(slot));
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
            w.phase = Phase::CqlDequeue;
            // Adding 2^24-1 decrements nonzero occupancy and advances the head.
            net_.fetch_add_read(w.memory, result(slot), w.offset, kRouteMask,
                                {result(slot) + 1, layout_.ring},
                                w.offset + sizeof(uint64_t), work_id(slot));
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
        Idle, Held, CqlEnqueue, CqlPublish, CqlWaitGrant, CqlDequeue, CqlRefetch,
        ShiftEnqueue, ShiftWaitGrant, ShiftClear, ShiftWaitSuccessor
    };
    struct Worker {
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
    uint64_t* result(size_t slot) { return scratch_ + slot * (1 + layout_.ring); }

    void finish(size_t slot) {
        auto& w = workers_[slot];
        w.phase = Phase::Idle;
        on_release_(slot);
    }

    void send_to(NodeId dest, const Message& m) {
        if (dest == self_) {
            local_messages_.push_back(m);
        } else {
            net_.send(dest, m, 0, false);
        }
    }

    void acquired(size_t slot) {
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
            if (!pending) {
                acquired(slot);
                return;
            }
            w.ticket = head + pending;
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
            if (!pending) throw std::runtime_error("dequeued an empty CQL ring");
            if (pending == 1) finish(slot);
            else {
                w.next_ticket = (old >> kRouteBits) + 1;
                cql_grant_or_refetch(slot, result(slot)[1 + layout_.index(w.next_ticket)]);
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
};

} // namespace lock::exclusive
