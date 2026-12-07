#include "lock/bench/client.h"
#include "lock/locks/handoff_state.h"
#include "lock/locks/handoff_layout.h"
#include "lock/locks/retirement_gc.h"
#include <cassert>
#include <algorithm>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

// A deterministic fake transport. Drive the production ClientEngine with
// explicitly ordered events; this does not simulate adapter ordering or DMA.
namespace {
using namespace lock;
struct Posted {
    rdma::CompletionKind kind;
    NodeId peer;
    WorkId id;
    uint64_t* result;
    Message message;
    size_t offset = 0;
    uint64_t inline_value = 0;
};
std::vector<Posted> posted;
NodeId failed_peer = 0;
}
namespace lock::rdma {
struct Transport::Impl {
    Config cfg;
    std::vector<uint64_t> words;
    size_t next;
    explicit Impl(Config c) : cfg(std::move(c)),
        words(cfg.memory_bytes / 8), next(cfg.memory_bytes - 16ULL * 1024 * 1024) {}
};
Transport::Transport(Config c) : impl_(std::make_unique<Impl>(std::move(c))) {}
Transport::~Transport() = default;
NodeId Transport::self() const { return impl_->cfg.self; }
void* Transport::at(size_t offset, size_t length) {
    if (offset > memory_bytes() || length > memory_bytes() - offset)
        throw std::out_of_range("fake MR");
    return reinterpret_cast<char*>(impl_->words.data()) + offset;
}
void* Transport::allocate(size_t length, size_t alignment) {
    impl_->next = (impl_->next + alignment - 1) & ~(alignment - 1);
    void* ptr = at(impl_->next, length);
    impl_->next += length;
    return ptr;
}
bool Transport::peer_failed(NodeId peer) const { return failed_peer && peer == failed_peer; }
size_t Transport::memory_bytes() const { return impl_->cfg.memory_bytes; }
size_t Transport::remote_memory_bytes(NodeId) const { return memory_bytes(); }
void Transport::send(NodeId peer, const Message& m, WorkId id, bool, size_t) {
    posted.push_back({CompletionKind::Send, peer, id, nullptr, m});
}
bool Transport::write(NodeId peer, const void*, size_t, size_t offset, WorkId id, bool signal) {
    posted.push_back({CompletionKind::Write, peer, id, nullptr, {}, offset});
    return signal;
}
bool Transport::write_inline(NodeId peer, uint64_t value, size_t offset,
                             WorkId id, bool signal, size_t lane) {
    if (!signal || lane != 0) throw std::runtime_error("unexpected inline marker mode");
    posted.push_back({CompletionKind::Write, peer, id, nullptr, {}, offset, value});
    return signal;
}
void Transport::write_inline_word_batch(NodeId peer, std::span<const InlineWordWrite> words,
                                        WorkId end) {
    for (size_t i = 0; i < words.size(); ++i) {
        const auto& word = words[i];
        posted.push_back({CompletionKind::Write, peer, i + 1 == words.size() ? end : 0,
                          nullptr, {}, word.offset, word.value});
    }
}
void Transport::read_range(NodeId peer, void* result, size_t, size_t offset, WorkId id) {
    posted.push_back({CompletionKind::Read, peer, id, static_cast<uint64_t*>(result), {}, offset});
}
void Transport::read_word(NodeId peer, uint64_t* result, size_t offset, WorkId id) {
    posted.push_back({CompletionKind::Read, peer, id, result, {}, offset});
}
void Transport::compare_swap(NodeId peer, uint64_t* result, size_t offset,
                             uint64_t, uint64_t, WorkId id) {
    posted.push_back({CompletionKind::CompareSwap, peer, id, result, {}, offset});
}
void Transport::poll_into(std::vector<Completion>& out, int) { out.clear(); }
} // namespace lock::rdma

namespace lock {
struct ClientEngineTestAccess {
    static rdma::Completion receive(Message m) {
        rdma::Completion c{};
        c.kind = rdma::CompletionKind::Receive;
        c.peer = m.sender;
        c.message = m;
        return c;
    }
    static rdma::Completion done(Posted p) {
        rdma::Completion c{};
        c.kind = p.kind; c.peer = p.peer; c.work_id = p.id;
        return c;
    }
    static Posted last(rdma::CompletionKind kind) {
        auto it = std::find_if(posted.rbegin(), posted.rend(),
                               [&](const Posted& p) { return p.kind == kind; });
        if (it == posted.rend()) throw std::runtime_error("missing posted operation");
        return *it;
    }
    static size_t writes() {
        return std::count_if(posted.begin(), posted.end(), [](const Posted& p) {
            return p.kind == rdma::CompletionKind::Write;
        });
    }
    static void require(bool ok) {
        if (!ok) throw std::runtime_error("empty critical section regression failed");
    }
    static void test_cas_shard_local_address() {
        rdma::Config nc;
        nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5;
        cfg.replicas = {1, 2, 3};
        cfg.backend = Backend::Cas;
        cfg.lock_count = 10'000;

        for (const bool guarded : {false, true}) {
            cfg.cas_release_guarded = guarded;
            ClientEngine engine(net, cfg);
            for (const LockId key : {1, 4, 9999}) {
                posted.clear();
                engine.ops_[0].lock = key;
                engine.ops_[0].retry_lock = true;
                engine.submit(0);
                const auto acquire = last(rdma::CompletionKind::CompareSwap);
                const auto offset = rdma::kFlagOffset + (key / 3) * sizeof(uint64_t);
                require(acquire.peer == cfg.replicas[key % 3] && acquire.offset == offset);

                *acquire.result = 1;
                engine.handle(done(acquire));
                const auto retry = last(rdma::CompletionKind::CompareSwap);
                require(retry.peer == acquire.peer && retry.offset == offset && retry.id != acquire.id);
                *retry.result = 0;
                engine.handle(done(retry));
                const auto data = last(rdma::CompletionKind::Write);
                require(data.offset == rdma::kDataOffset + key * sizeof(uint64_t));
                engine.handle(done(data));

                const auto release = last(guarded ? rdma::CompletionKind::CompareSwap
                                                  : rdma::CompletionKind::Write);
                require(release.peer == acquire.peer && release.offset == offset);
                if (guarded) *release.result = 1;
                engine.handle(done(release));
                require(engine.requests_.empty() && engine.awaited_.empty());
            }
        }
    }
    static void test_empty_sections() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1,2,3};
        cfg.critical_section_ops = 0; cfg.lock_count = 1;
        // CAS still waits for the actual unlock CQE; no data WRITE.
        {
            cfg.backend = Backend::Cas;
            ClientEngine e(net, cfg);
            posted.clear(); e.submit(0);
            auto cas = last(rdma::CompletionKind::CompareSwap);
            *cas.result = 0; e.handle(done(cas));
            require(writes() == 0);
            e.finish_empty_sections();
            require(writes() == 1);
            auto unlock = last(rdma::CompletionKind::Write);
            require(unlock.offset == rdma::kFlagOffset && !e.requests_.empty());
            e.handle(done(unlock));
            require(e.requests_.empty() && e.awaited_.empty());
        }
        // Mu still requires its replicated RELEASE and server ACK.
        {
            cfg.backend = Backend::Mu;
            ClientEngine e(net, cfg);
            posted.clear(); e.submit(0);
            const auto request = e.ops_[0].request;
            e.handle(receive(message(Kind::Grant, 1, 0, request)));
            e.finish_empty_sections();
            require(writes() == 0 && !e.requests_.empty());
            require(message_kind(last(rdma::CompletionKind::Send).message) == Kind::Release);
            e.handle(receive(message(Kind::ReleaseAck, 1, 0, request)));
            require(e.requests_.empty());
        }
        // A prepared same-client successor chain must drain iteratively,
        // never re-enter a releasing predecessor or issue a protected WRITE.
        {
            cfg.backend = Backend::Handoff; cfg.outstanding = 3;
            cfg.handoff_peer_read = false;
            ClientEngine e(net, cfg);
            posted.clear();
            std::array<RequestId, 3> requests{};
            const RequestId predecessor = make_request_id(4, 99);
            for (size_t i = 0; i < requests.size(); ++i) {
                e.submit(i); requests[i] = e.ops_[i].request;
                auto order = message(Kind::Order, 1, 0, requests[i]);
                order.other = i ? requests[i-1] : predecessor;
                order.position = i + 1; order.value = i + 1;
                e.handle(receive(order));
            }
            for (size_t i = 0; i + 1 < requests.size(); ++i) {
                auto next = message(Kind::Next, 1, 0, requests[i]);
                next.other = requests[i+1]; next.position = i+1; next.value = i+2;
                e.handle(receive(next));
            }
            auto first = message(Kind::Handoff, 4, 0, requests[0]);
            first.other = predecessor; first.position = 1;
            e.handle(receive(first));
            require(writes() == 0 && e.empty_sections_.size() == 1);
            e.finish_empty_sections();
            require(e.empty_sections_.empty() && e.requests_.empty());
            require(writes() == 3 && e.handoffs_sent_ == 2 && e.handoffs_received_ == 3);
            size_t markers = 0;
            for (const auto& p : posted) {
                if (p.kind != rdma::CompletionKind::Write) continue;
                ++markers;
                require(p.offset == handoff_marker_offset(net.memory_bytes(), markers));
                require(p.inline_value == requests[markers-1]);
                e.handle(done(p));
            }
            require(markers == 3 && e.markers_drained());
            for (size_t i = 0; i < requests.size(); ++i) {
                auto ack = message(Kind::ReleaseAck, 1, 0, requests[i]);
                ack.position = i+1; e.handle(receive(ack));
            }
            require(e.retired_.empty() && e.awaited_.empty());
        }
        // Zero-work peer READ winner publishes a proof and still consumes
        // the redundant normal HANDOFF after local retirement.
        {
            cfg.outstanding = 1; cfg.handoff_peer_read = true;
            ClientEngine e(net, cfg);
            posted.clear(); e.submit(0);
            const auto request = e.ops_[0].request;
            const auto predecessor = make_request_id(4, 100);
            auto order = message(Kind::Order, 1, 0, request);
            order.other = predecessor; order.position = 1; order.value = 1;
            e.handle(receive(order));
            auto read = last(rdma::CompletionKind::Read);
            *read.result = predecessor; e.handle(done(read));
            require(writes() == 0);
            e.finish_empty_sections();
            require(writes() == 1 && e.read_receipts_.size() == 1);
            require(*static_cast<uint64_t*>(net.at(peer_completion_offset(request), 8)) == request);
            e.handle(done(last(rdma::CompletionKind::Write)));
            auto late = message(Kind::Handoff, 4, 0, request);
            late.other = predecessor; late.position = 1; e.handle(receive(late));
            auto ack = message(Kind::ReleaseAck, 1, 0, request);
            ack.position = 1; e.handle(receive(ack));
            require(e.read_receipts_.empty() && e.retired_.empty() &&
                    e.requests_.empty() && e.awaited_.empty());
        }
    }
    static void test_inline_marker_backpressure() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1,2,3}; cfg.backend = Backend::Handoff;
        cfg.critical_section_ops = 0; cfg.lock_count = 1;
        ClientEngine e(net, cfg);
        posted.clear();
        const size_t budget = e.marker_credit_;
        std::vector<RequestId> ids;
        std::vector<Posted> markers;
        for (size_t i = 0; i <= budget; ++i) {
            e.submit(0);
            ids.push_back(e.ops_[0].request);
            auto order = message(Kind::Order, 1, 0, ids.back());
            order.position = i+1; order.value = i;
            e.handle(receive(order));
            e.finish_empty_sections();
            if (i < budget) {
                auto p = last(rdma::CompletionKind::Write);
                require(p.inline_value == ids.back());
                markers.push_back(p);
            }
        }
        require(writes() == budget && e.deferred_marker_slots_.size() == 1);
        require(e.requests_.size() == 1 && !e.markers_drained());
        bool threw = false;
        try { e.handle(done(markers[1])); } catch (const std::runtime_error&) { threw = true; }
        require(threw && e.markers_completed_ == 0);
        e.handle(done(markers.front()));
        require(writes() == budget + 1 && e.deferred_marker_slots_.empty());
        require(e.requests_.empty());
        markers.push_back(last(rdma::CompletionKind::Write));
        require(markers.back().inline_value == ids.back());
        threw = false;
        try { e.handle(done(markers.front())); } catch (const std::runtime_error&) { threw = true; }
        require(threw);
        for (size_t i = 1; i < markers.size(); ++i) e.handle(done(markers[i]));
        require(e.markers_drained());
        for (size_t i = 0; i < ids.size(); ++i) {
            auto ack = message(Kind::ReleaseAck, 1, 0, ids[i]);
            ack.position = i+1; e.handle(receive(ack));
        }
        require(e.retired_.empty() && e.awaited_.empty());
    }
    static void test_retirement_gc() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1,2,3}; cfg.backend = Backend::Handoff;
        cfg.critical_section_ops = 0; cfg.lock_count = 1; cfg.handoff_gc = true;
        ClientEngine e(net, cfg);
        posted.clear();
        auto order = [&](uint64_t pos) {
            e.submit(0);
            const auto id = e.ops_[0].request;
            auto m = message(Kind::Order, 1, 0, id);
            m.position = pos; m.value = pos;
            e.handle(receive(m));
            return id;
        };
        auto next = [&](RequestId id, uint64_t pos, RequestId successor) {
            auto m = message(Kind::Next, 1, 0, id);
            m.other = successor; m.position = pos; m.value = pos+1;
            e.handle(receive(m));
        };
        const auto successor = make_request_id(4, 100);
        const auto a = order(1);
        next(a, 1, successor);
        e.finish_empty_sections();
        require(e.retired_.empty() && e.gc_next_reclaimed_ == 1);
        e.handle(done(last(rdma::CompletionKind::Write)));
        const auto b = order(2);
        e.finish_empty_sections();
        require(e.retired_.contains(b));
        e.handle(done(last(rdma::CompletionKind::Write)));
        next(b, 2, successor);
        require(e.retired_.empty() && e.gc_next_reclaimed_ == 2);
        const auto x = order(3);
        e.finish_empty_sections(); e.handle(done(last(rdma::CompletionKind::Write)));
        const auto y = order(4);
        e.finish_empty_sections(); e.handle(done(last(rdma::CompletionKind::Write)));
        require(e.retired_.size() == 2);
        const std::array bad{x, b};
        bool threw = false;
        try { e.handle(receive(retirement_gc_message(1, 0, bad))); }
        catch (const std::runtime_error&) { threw = true; }
        require(threw && e.retired_.size() == 2);
        const std::array valid{x,y};
        auto packet = receive(retirement_gc_message(1, 0, valid));
        packet.lane = 1;
        threw = false;
        try { e.handle(packet); } catch (const std::runtime_error&) { threw = true; }
        require(threw && e.retired_.size() == 2);
        packet.lane = 0; e.handle(packet);
        require(e.retired_.empty() && e.gc_ack_records_ == 2 && e.gc_ack_messages_ == 1);
        threw = false;
        try { e.handle(packet); } catch (const std::runtime_error&) { threw = true; }
        require(threw);
        require(e.markers_drained() && e.requests_.empty() && e.awaited_.empty());

        HandoffState state(1, 2, true);
        auto ma = message(Kind::Acquire, 5, 0, a);
        auto mb = message(Kind::Acquire, 5, 0, b);
        state.admit(ma); state.committed({0, ma});
        state.admit(mb);
        auto actions = state.committed({1, mb});
        require(actions.size() == 2 && message_kind(actions[1].message) == Kind::Next);
        require(state.retire([&](uint64_t i) { return i == 0 ? a : 0; }).actions.empty());
        auto tail = state.retire([&](uint64_t i) { return i == 1 ? b : 0; });
        require(tail.actions.size() == 1 && tail.actions[0].message.request == b);
        auto mc = message(Kind::Acquire, 5, 0, x);
        state.admit(mc);
        auto after = state.committed({2, mc});
        require(after.size() == 1 && after[0].message.other == 0);
    }
    static void test_fixed_deadline_handoff() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.lock_count = 1;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        ClientEngine e(net, cfg);
        posted.clear();
        e.submit(0);
        const auto id = e.ops_[0].request;
        const auto a = make_request_id(4, 1), c = make_request_id(6, 1);
        require(posted.back().message.deadline_ns == e.ops_[0].deadline_ns);
        auto order = message(Kind::Order, 1, 0, id);
        order.other = a; order.position = 1; order.value = 4;
        auto handoff = message(Kind::Handoff, 4, 0, id);
        handoff.other = a; handoff.position = 1;
        auto grant = message(Kind::Grant, 1, 0, id);
        grant.position = 1;
        auto next = message(Kind::Next, 1, 0, id);
        next.other = c; next.position = 1; next.value = 2;
        e.handle(receive(handoff)); // Arrives before ORDER.
        e.handle(receive(next));
        require(writes() == 0);
        e.handle(receive(order));
        e.handle(receive(grant));
        require(writes() == 1 && last(rdma::CompletionKind::Write).peer == 3);
        auto& stalled = e.replica_markers_[0];
        stalled.posted = e.marker_credit_;
        e.handle(done(last(rdma::CompletionKind::Write)));
        require(message_kind(posted.back().message) == Kind::Handoff && posted.back().peer == 6);
        std::vector<rdma::Completion> copies;
        e.post_replica_markers();
        for (const auto& p : posted)
            if (p.inline_value == id) copies.push_back(done(p));
        require(copies.size() == 2 && copies[0].peer == 2 && copies[1].peer == 3);
        e.handle({rdma::CompletionKind::PeerFailed, 1});
        e.handle(copies[0]);
        e.handle(copies[1]);
        e.handle(done(last(rdma::CompletionKind::Send)));
        require(e.markers_drained());

        auto ready = message(Kind::RecoveryReady, 2);
        ready.position = 5;
        e.handle(receive(ready));
        require(e.leader() == 2 && e.retired_.empty());
        e.submit(0);
        require(posted.back().peer == 2 && posted.back().message.request != id);

        const auto retry = e.ops_[0].request;
        e.ops_[0].deadline_ns = 1;
        auto expired = message(Kind::Order, 2, 0, retry);
        expired.value = 5;
        const auto old_writes = writes();
        e.handle(receive(expired));
        e.finish_empty_sections();
        require(writes() == old_writes && e.skipped_ == 1 && e.ops_[0].retry_lock);
    }

    static void test_multilane_promotion_waits_for_all_boundaries() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.mu_lanes = 2; cfg.lock_count = 2; cfg.critical_section_ops = 0;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        ClientEngine e(net, cfg);
        auto lane1 = message(Kind::RecoveryReady, 2);
        lane1.lane = 1;
        lane1.position = 102;
        auto lane0 = message(Kind::RecoveryReady, 2);
        lane0.position = 6;
        e.handle(receive(lane1));
        e.handle(receive(lane1));
        require(e.leader() == 1);
        e.handle(receive(lane0));
        require(e.leader() == 2 && e.recovery_prefix_[0] == 6 && e.recovery_prefix_[1] == 102);
        lane1.position = 101;
        bool rejected = false;
        try { e.handle(receive(lane1)); } catch (const std::runtime_error&) { rejected = true; }
        require(rejected);
    }

    static void test_promotion_drops_old_marker_destination() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.lock_count = 1;
        cfg.critical_section_ops = 0;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        ClientEngine e(net, cfg);

        auto& old = e.replica_markers_.front();
        old.posted = e.marker_credit_;
        for (size_t i = 0; i < e.marker_credit_; ++i)
            old.pending.emplace_back(i, make_request_id(5, i + 1));
        require(e.marker_backpressure() && !e.markers_drained());

        auto ready = message(Kind::RecoveryReady, 2);
        ready.position = 2 * e.marker_credit_;
        e.handle(receive(ready));
        // Promotion is sufficient. The old QP need not report failure or
        // complete any old WRs before we can continue using the survivors.
        require(e.leader() == 2 && !e.marker_backpressure() && e.markers_drained());
        posted.clear();
        const size_t count = 2 * e.marker_credit_ + 8;
        e.measurement_begin_ = ClientEngine::Clock::now();
        e.measurement_end_ = e.measurement_begin_ + std::chrono::minutes(1);
        e.latency_samples_.prepare(count);
        for (size_t i = 0; i < count; ++i) {
            require(!e.marker_backpressure());
            e.submit(0);
            const auto id = e.ops_[0].request;
            require(posted.back().peer == 2);
            auto order = message(Kind::Order, 2, 0, id);
            order.position = i;
            order.value = ready.position + i;
            e.handle(receive(order));
            e.finish_empty_sections();

            const size_t first = posted.size();
            e.post_replica_markers();
            require(posted.size() == first + 2);
            for (size_t offset = 0; offset < 2; ++offset) {
                const auto& copy = posted[first + offset];
                require(copy.peer == 2 + offset && copy.inline_value == id);
                e.handle(done(copy));
            }
            auto ack = message(Kind::ReleaseAck, 2, 0, id);
            ack.position = i;
            e.handle(receive(ack));
        }
        // A late old CQE cannot change the surviving replicas' credits.
        e.handle({rdma::CompletionKind::Write, 1, ClientEngine::kMarkerTokenBase + 1});
        require(e.completed_after_promotion_ == count && e.markers_drained());
    }

    static void test_marker_batch_fifo() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        cfg.marker_batch = 4;
        ClientEngine e(net, cfg);
        for (auto& replica : e.replica_markers_)
            for (size_t i = 0; i < 5; ++i)
                replica.pending.emplace_back(i * 2, make_request_id(5, i + 1));
        posted.clear();
        e.post_replica_markers();
        require(posted.size() == 15);
        for (size_t i = 0; i < 3; ++i) {
            const size_t first = i * 5;
            require(posted[first].id == 0 && posted[first + 2].id == 0);
            require(posted[first + 3].id == ClientEngine::kMarkerTokenBase + 4);
            require(posted[first + 4].id == ClientEngine::kMarkerTokenBase + 5);
            require(posted[first + 4].offset == handoff_marker_offset(net.memory_bytes(), 8, true));
            bool rejected = false;
            try { e.handle(done(posted[first + 4])); }
            catch (const std::runtime_error&) { rejected = true; }
            require(rejected);
            e.handle(done(posted[first + 3]));
            require(e.replica_markers_[i].completed == 4);
            e.handle(done(posted[first + 4]));
            require(e.replica_markers_[i].cqes == 2 && e.replica_markers_[i].posts == 2);
        }
        require(e.markers_drained());
    }

    static void test_stalled_follower_markers_do_not_block_leader() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        ClientEngine e(net, cfg);
        auto& follower = e.replica_markers_[1];
        follower.posted = e.marker_credit_; // No completion or error from replica 2.
        for (size_t i = 0; i < 2 * e.marker_credit_; ++i) {
            require(!e.marker_backpressure());
            e.queue_replica_marker(i, make_request_id(5, i + 1));
            posted.clear();
            e.post_replica_markers();
            require(posted.size() == 2 && posted[0].peer == 1 && posted[1].peer == 3);
            e.handle(done(posted[0]));
            e.handle(done(posted[1]));
        }
        require(e.markers_drained() && !e.marker_backpressure());
        require(follower.pending.size() == e.marker_credit_ && follower.dropped == e.marker_credit_);
        // If replica 2 later becomes leader its queue is required again.
        e.handle(receive(message(Kind::RecoveryReady, 2)));
        require(e.marker_backpressure() && !e.markers_drained());
    }

    static void test_leader_only_markers_follow_promotion() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        cfg.leader_only_markers = true;
        ClientEngine e(net, cfg);
        auto check_destination = [&](NodeId expected, size_t slot) {
            posted.clear();
            e.queue_replica_marker(slot, make_request_id(5, slot + 1));
            e.post_replica_markers();
            require(posted.size() == 1 && posted[0].peer == expected);
            e.handle(done(posted[0]));
            require(e.markers_drained());
        };
        check_destination(1, 0);
        e.handle(receive(message(Kind::RecoveryReady, 2)));
        check_destination(2, 1);
        require(e.replica_markers_[2].posted == 0);
    }

    static void test_fixed_batched_release_acks() {
        rdma::Config nc;
        nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1, 2, 3}; cfg.backend = Backend::Handoff;
        cfg.lock_count = 1;
        cfg.batch_release_acks = true;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        ClientEngine e(net, cfg);
        e.submit(0);
        const auto live = e.ops_[0].request;
        const auto retired = make_request_id(5, 90);
        e.retired_.emplace(retired, ClientEngine::Retired{0, 1, make_request_id(6, 1), 2});
        const std::array ids{retired, live};
        e.handle(receive(retirement_gc_message(1, 0, ids)));
        require(e.retired_.empty() && e.ops_[0].leader_retired && e.gc_ack_records_ == 2);
        e.handle(receive(message(Kind::RecoveryReady, 2)));
        e.submit(0);
        const std::array new_id{e.ops_[0].request};
        e.handle(receive(retirement_gc_message(1, 0, new_id)));
        require(!e.ops_[0].leader_retired); // Old tenure cannot clean up new state.
        e.handle(receive(retirement_gc_message(2, 0, new_id)));
        require(e.ops_[0].leader_retired);
    }

    static ClientConfig reader_cohort_config(uint64_t cap) {
        ClientConfig cfg;
        cfg.self = 5;
        cfg.replicas = {1, 2, 3};
        cfg.backend = Backend::Handoff;
        cfg.lock_count = 1;
        cfg.outstanding = 4;
        cfg.deadline = {10'000'000'000, 1'000, 100'000, 0};
        cfg.handoff_read_percent = 100;
        cfg.handoff_local_cohort_max = cap;
        return cfg;
    }

    static void start_read_measurement(ClientEngine& engine) {
        engine.latency_samples_.prepare(8);
        engine.measurement_begin_ = ClientEngine::Clock::now();
        engine.measurement_end_ = engine.measurement_begin_ + std::chrono::seconds(10);
        posted.clear();
    }

    static Message reader_order(const ClientEngine& engine, size_t slot, uint64_t log_slot = 4) {
        auto order = message(Kind::Order, engine.leader(), 0, engine.ops_[slot].request);
        order.value = log_slot;
        return order;
    }

    static void test_reader_cohort_drains_before_handoff() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientEngine engine(net, reader_cohort_config(4));
        start_read_measurement(engine);
        // Force a WRITE representative while the queued arrivals use the read workload.
        engine.ops_[0].retry_lock = true;
        engine.submit(0);
        engine.submit(1);
        engine.submit(2);
        const auto owner = engine.ops_[0].request;
        require(posted.size() == 1 && engine.requests_.size() == 1 && engine.local_waiting_ == 2);
        auto order = reader_order(engine, 0);
        order.other = make_request_id(4, 1);
        engine.handle(receive(order));
        require(posted.size() == 1); // A contended ORDER grants no authority.
        auto handoff = message(Kind::Handoff, 4, 0, owner);
        handoff.other = order.other;
        engine.handle(receive(handoff));
        engine.handle(done(last(rdma::CompletionKind::Write)));
        const auto read = last(rdma::CompletionKind::Read);
        require(read.peer == 3 && read.offset == rdma::kDataOffset &&
                read.result == engine.ops_[1].data_value);
        require(engine.ops_[0].phase == ClientEngine::Phase::HoldingCohort);
        require(!engine.ops_[1].request && engine.local_waiting_ == 1);
        engine.post_replica_markers();
        require(posted.size() == 3 && engine.replica_markers_[0].pending.empty());

        auto next = message(Kind::Next, 1, 0, owner);
        next.other = make_request_id(6, 1);
        next.value = 1;
        engine.handle(receive(next));
        require(posted.size() == 3);
        engine.handle(done(read));
        const auto sent = posted.back();
        require(message_kind(sent.message) == Kind::Handoff && sent.peer == 6 &&
                sent.message.other == owner);
        require(engine.replica_markers_[0].pending.size() == 1 &&
                engine.replica_markers_[0].pending.front() == std::pair<uint64_t, RequestId>{4, owner});
        require(engine.protected_reads_ == 1 && engine.borrowed_reads_ == 1 && engine.completed_ == 2);
        require(engine.local_waiting_ == 1 && engine.requests_.empty());
        engine.try_start_local_owner(2);
        require(message_kind(posted.back().message) == Kind::Acquire &&
                posted.back().message.request != owner);
    }

    static void test_reader_cohort_cap_and_writer_fifo() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        for (const auto cap : {0, 1, 2, 3}) {
            ClientEngine engine(net, reader_cohort_config(cap));
            start_read_measurement(engine);
            for (size_t slot = 0; slot < 3; ++slot) engine.submit(slot);
            require(posted.size() == (cap == 0 ? 3 : 1));
            engine.handle(receive(reader_order(engine, 0)));
            const auto count = std::max(1, cap);
            for (int i = 0; i < count; ++i) {
                const auto read = posted.back();
                require(read.kind == rdma::CompletionKind::Read && read.result == engine.ops_[i].data_value);
                require(engine.replica_markers_[0].pending.empty());
                engine.handle(done(read));
            }
            require(engine.borrowed_reads_ == static_cast<size_t>(count - 1));
            require(engine.replica_markers_[0].pending.size() == 1);
            require(engine.local_waiting_ == static_cast<size_t>(cap == 0 ? 0 : 3 - count));
        }

        ClientEngine engine(net, reader_cohort_config(4));
        start_read_measurement(engine);
        engine.submit(0);
        engine.ops_[1].retry_lock = true; // FIFO head is a WRITE and must acquire remotely.
        engine.submit(1);
        engine.submit(2);
        engine.handle(receive(reader_order(engine, 0)));
        engine.handle(done(posted.back()));
        require(engine.borrowed_reads_ == 0 && engine.local_waiting_ == 2);
        engine.try_start_local_owner(2);
        require(engine.requests_.empty());
        engine.try_start_local_owner(1);
        require(engine.requests_.size() == 1);
        engine.handle(receive(reader_order(engine, 1, 5)));
        require(posted.back().kind == rdma::CompletionKind::Write);
        engine.handle(done(posted.back()));
        require(posted.back().kind == rdma::CompletionKind::Read &&
                posted.back().result == engine.ops_[2].data_value);
        engine.handle(done(posted.back()));
        require(engine.borrowed_reads_ == 1 && engine.local_waiting_ == 0 && engine.requests_.empty());
    }

    static void test_reader_cohort_admission_closes() {
        enum class Closure { Deadline, Ack, BatchedAck, LeaderFailure, Next };
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        // Each case changes the owner after a protected READ has been posted.
        for (const auto reason : {Closure::Deadline, Closure::Ack, Closure::BatchedAck,
                                  Closure::LeaderFailure, Closure::Next}) {
            auto cfg = reader_cohort_config(4);
            cfg.batch_release_acks = reason == Closure::BatchedAck;
            ClientEngine engine(net, cfg);
            start_read_measurement(engine);
            engine.submit(0);
            engine.submit(1);
            engine.handle(receive(reader_order(engine, 0)));
            auto read = posted.back();
            const auto owner = engine.ops_[0].request;
            if (reason == Closure::Deadline) {
                engine.ops_[0].deadline_ns = 1; // Model insufficient time left for a new READ.
            } else if (reason == Closure::Ack) {
                auto ack = message(Kind::ReleaseAck, 1, 0, owner);
                engine.handle(receive(ack));
            } else if (reason == Closure::BatchedAck) {
                const std::array ids{owner};
                engine.handle(receive(retirement_gc_message(1, 0, ids)));
            } else if (reason == Closure::LeaderFailure) {
                failed_peer = 1;
                engine.handle({rdma::CompletionKind::PeerFailed, 1});
            } else {
                auto next = message(Kind::Next, 1, 0, owner);
                next.other = make_request_id(6, 1);
                next.value = 1;
                engine.handle(receive(next));
            }
            engine.handle(done(read));
            require(engine.borrowed_reads_ == 0 && engine.local_waiting_ == 1 &&
                    engine.ops_[0].phase == ClientEngine::Phase::Idle);
            if (reason == Closure::LeaderFailure) {
                engine.try_start_local_owner(1);
                require(engine.requests_.empty());
                failed_peer = 0;
            }
        }
    }

    static void test_reader_cohort_takeover_preserves_local_waiters() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        for (bool started : {false, true}) {
            ClientEngine engine(net, reader_cohort_config(4));
            start_read_measurement(engine);
            for (size_t slot = 0; slot < 3; ++slot) engine.submit(slot);
            if (started) {
                engine.handle(receive(reader_order(engine, 0)));
                engine.handle(done(posted.back()));
                require(engine.local_waiting_ == 1 && engine.awaited_.size() == 1);
            }
            const auto old_id = engine.ops_[0].request;
            const auto pending = posted.back();
            auto ready = message(Kind::RecoveryReady, 2);
            ready.position = 5;
            engine.handle(receive(ready));
            if (started) {
                // The old effects have resolved at the barrier. Consume the late CQE,
                // then retire the owner without starting the next queued reader.
                engine.handle(done(pending));
                require(engine.borrowed_reads_ == 1 && engine.local_waiting_ == 1 &&
                        posted.size() == 3 && engine.completed_after_promotion_ == 0);
            } else {
                require(engine.local_waiting_ == 2 && engine.ops_[0].retry_lock);
            }
            require(engine.requests_.empty());
            engine.try_start_local_owner(started ? 2 : 1);
            const auto fresh = posted.back();
            require(fresh.peer == 2 && message_kind(fresh.message) == Kind::Acquire &&
                    fresh.message.request != old_id);
        }
    }

    static void test_empty_handoff_cohort() {
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        auto cfg = reader_cohort_config(4);
        cfg.critical_section_ops = 0;
        cfg.handoff_read_percent = 0;
        ClientEngine engine(net, cfg);
        start_read_measurement(engine);
        for (size_t slot = 0; slot < 4; ++slot) engine.submit(slot);
        const auto owner = engine.ops_[0].request;
        engine.handle(receive(reader_order(engine, 0)));
        require(engine.replica_markers_[0].pending.empty());
        engine.finish_empty_sections();
        require(posted.size() == 1 && message_kind(posted.front().message) == Kind::Acquire);
        require(engine.replica_markers_[0].pending.size() == 1 &&
                engine.replica_markers_[0].pending.front() == std::pair<uint64_t, RequestId>{4, owner});
        require(engine.completed_ == 4 && engine.borrowed_pairs_ == 3 &&
                engine.borrowed_reads_ == 0 && engine.protected_reads_ == 0);
        require(engine.requests_.empty() && !engine.local_waiting_ && engine.awaited_.empty());
    }

    static void run() {
        test_cas_shard_local_address();
        test_empty_sections();
        test_retirement_gc();
        test_fixed_deadline_handoff();
        test_promotion_drops_old_marker_destination();
        test_multilane_promotion_waits_for_all_boundaries();
        test_marker_batch_fifo();
        test_stalled_follower_markers_do_not_block_leader();
        test_leader_only_markers_follow_promotion();
        test_fixed_batched_release_acks();
        test_reader_cohort_drains_before_handoff();
        test_reader_cohort_cap_and_writer_fifo();
        test_reader_cohort_admission_closes();
        test_reader_cohort_takeover_preserves_local_waiters();
        test_empty_handoff_cohort();
        test_inline_marker_backpressure();
        rdma::Config nc; nc.self = 5;
        rdma::Transport net(nc);
        ClientConfig cfg;
        cfg.self = 5; cfg.replicas = {1,2,3}; cfg.backend = Backend::Handoff;
        cfg.handoff_peer_read = true; cfg.lock_count = 1;
        ClientEngine e(net, cfg);
        const auto a = make_request_id(4, 9);
        auto begin = [&](RequestId predecessor, uint64_t pos) {
            posted.clear();
            e.submit(0);
            const auto request = e.ops_[0].request;
            auto order = message(Kind::Order, 1, 0, request);
            order.other = predecessor; order.position = pos; order.value = pos;
            e.handle(receive(order));
            return request;
        };
        auto handoff = [&](RequestId request, RequestId predecessor, uint64_t pos) {
            auto m = message(Kind::Handoff, request_node(predecessor), 0, request);
            m.other = predecessor; m.position = pos;
            return m;
        };
        auto finish = [&](RequestId request, uint64_t pos) {
            e.handle(done(last(rdma::CompletionKind::Write))); // protected WRITE
            e.handle(done(last(rdma::CompletionKind::Write))); // marker WRITE
            auto ack = message(Kind::ReleaseAck, 1, 0, request);
            ack.position = pos; e.handle(receive(ack));
            assert(e.retired_.empty());
            assert(e.requests_.empty());
            assert(*static_cast<uint64_t*>(net.at(peer_completion_offset(request), 8))
                   == request);
        };
        // READ first; even after operation completion and reuse, the old
        // valid HANDOFF must be consumed without touching the new request.
        auto b = begin(a, 1);
        auto read = last(rdma::CompletionKind::Read);
        *read.result = a;
        e.handle(done(read));
        assert(writes() == 1 && e.activation_by_read_ == 1);
        finish(b, 1);
        auto c = begin(a, 2);
        assert(e.read_receipts_.size() == 1);
        auto invalid = handoff(b, a, 1); ++invalid.position;
        bool threw = false;
        try { e.handle(receive(invalid)); } catch (const std::runtime_error&) { threw = true; }
        assert(threw && e.read_receipts_.size() == 1 && writes() == 0);
        e.handle(receive(handoff(b, a, 1)));
        assert(writes() == 0 && e.read_receipts_.empty() && e.redundant_handoffs_ == 1);
        // HANDOFF first, including completion of the protected operation
        // before the outstanding READ returns. Buffer remains pinned.
        read = last(rdma::CompletionKind::Read);
        e.handle(receive(handoff(c, a, 2)));
        assert(writes() == 1);
        finish(c, 2);
        assert(e.ops_[0].read_pending);
        threw = false;
        try { e.submit(0); } catch (const std::logic_error&) { threw = true; }
        assert(threw);
        *read.result = a; e.handle(done(read));
        assert(!e.ops_[0].read_pending && writes() == 2);
        // A ring collision / unrelated generation is never a release proof.
        auto d = begin(a, 3);
        read = last(rdma::CompletionKind::Read);
        const auto collision = make_request_id(4, 9 + kPeerCompletionSlots);
        assert(peer_completion_offset(collision) == peer_completion_offset(a));
        *read.result = collision; e.handle(done(read));
        assert(writes() == 0 && e.read_misses_ == 1);
        e.handle(receive(handoff(d, a, 3))); finish(d, 3);
        // Same-client predecessor can be checked locally.
        auto local = begin(d, 4);
        assert(e.local_probes_ == 1 && writes() == 1);
        finish(local, 4); e.handle(receive(handoff(local, d, 4)));
        assert(e.read_receipts_.empty() && e.awaited_.empty());
        // Handoff already arrived before ORDER: do not issue a READ.
        posted.clear(); e.submit(0); auto early = e.ops_[0].request;
        e.handle(receive(handoff(early, a, 5)));
        auto order = message(Kind::Order, 1, 0, early);
        order.other = a; order.position = 5; order.value = 5;
        e.handle(receive(order));
        assert(writes() == 1 && !e.ops_[0].read_pending);
        finish(early, 5);
        // Leader ordering invariant for ACK reclamation and receipt drain:
        // if A is named as predecessor, NEXT precedes ACK for A.
        HandoffState state(1, 2);
        auto ma = message(Kind::Acquire, 4, 0, a);
        auto mb = message(Kind::Acquire, 5, 0, b);
        state.admit(ma); state.committed({0, ma}); state.admit(mb);
        auto ordered = state.committed({1, mb});
        assert(ordered.size() == 2 && message_kind(ordered[1].message) == Kind::Next);
        auto retired = state.retire([&](uint64_t slot) { return slot == 0 ? a : 0; });
        assert(retired.actions.size() == 1);
        assert(message_kind(retired.actions[0].message) == Kind::ReleaseAck);
        assert(retired.actions[0].message.request == ordered[1].message.request);
    }
};
}
int main() { lock::ClientEngineTestAccess::run(); }
