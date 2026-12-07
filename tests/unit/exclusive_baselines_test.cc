#include "lock/bench/exclusive_baselines.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <deque>
#include <stdexcept>

namespace {
using namespace lock;
using namespace lock::exclusive;
using rdma::Completion;
using rdma::CompletionKind;

void expect(bool ok, const char* reason) {
    if (!ok) throw std::runtime_error(reason);
}

enum class Verb { Cas, Faa, Dequeue, Read, Write, Send };
struct Work {
    Verb verb;
    NodeId from, to;
    WorkId id;
    size_t offset = 0;
    uint64_t expected = 0, value = 0;
    uint64_t* result = nullptr;
    std::span<uint64_t> prefetch{};
    size_t read_offset = 0;
    Message message{};
};

struct Fabric {
    explicit Fabric(Layout layout) : memory(layout.bytes_per_lock() / sizeof(uint64_t)) {}

    uint64_t& at(size_t offset) {
        return memory.at((offset - rdma::kLogOffset) / sizeof(uint64_t));
    }
    bool pending(NodeId from, Verb verb) const {
        return std::any_of(work.begin(), work.end(), [=](const Work& w) {
            return w.from == from && w.verb == verb;
        });
    }
    void execute(NodeId from, Verb verb) {
        const auto it = std::find_if(work.begin(), work.end(), [=](const Work& w) {
            return w.from == from && w.verb == verb;
        });
        expect(it != work.end(), "requested verb was not posted");
        const auto w = *it;
        work.erase(it);
        Completion result{CompletionKind::Send, w.to, w.id};
        switch (verb) {
        case Verb::Cas:
            result.kind = CompletionKind::CompareSwap;
            *w.result = at(w.offset);
            if (*w.result == w.expected) at(w.offset) = w.value;
            break;
        case Verb::Faa:
        case Verb::Dequeue:
            result.kind = verb == Verb::Faa ? CompletionKind::FetchAdd : CompletionKind::Read;
            *w.result = at(w.offset);
            at(w.offset) += w.value;
            for (size_t i = 0; i < w.prefetch.size(); ++i)
                w.prefetch[i] = at(w.read_offset + i * sizeof(uint64_t));
            break;
        case Verb::Read:
            result.kind = CompletionKind::Read;
            *w.result = at(w.offset);
            break;
        case Verb::Write:
            result.kind = CompletionKind::Write;
            at(w.offset) = w.value;
            break;
        case Verb::Send:
            events[w.to].push_back({CompletionKind::Receive, w.from, 0, 0, w.message});
            return;
        }
        events[from].push_back(result);
    }

    template<class Client>
    void deliver(NodeId node, CompletionKind kind, Client& client) {
        auto& queue = events.at(node);
        const auto it = std::find_if(queue.begin(), queue.end(), [=](const Completion& c) {
            return c.kind == kind;
        });
        expect(it != queue.end(), "requested completion is not available");
        const auto c = *it;
        queue.erase(it);
        client.handle(c);
        client.drain_local();
    }

    std::vector<uint64_t> memory;
    std::deque<Work> work;
    std::array<std::deque<Completion>, 4> events;
};

struct Network {
    Fabric& fabric;
    NodeId node;
    std::vector<uint64_t> scratch;

    NodeId self() const { return node; }
    void* allocate(size_t bytes, size_t) {
        scratch.resize(bytes / sizeof(uint64_t));
        return scratch.data();
    }
    void compare_swap(NodeId dest, uint64_t* result, size_t offset,
                      uint64_t expected, uint64_t desired, WorkId id) {
        fabric.work.push_back({Verb::Cas, node, dest, id, offset, expected, desired, result});
    }
    void fetch_add(NodeId dest, uint64_t* result, size_t offset, uint64_t add, WorkId id) {
        fabric.work.push_back({Verb::Faa, node, dest, id, offset, 0, add, result});
    }
    void fetch_add_read(NodeId dest, uint64_t* result, size_t offset, uint64_t add,
                        std::span<uint64_t> prefetch, size_t read_offset, WorkId id) {
        fabric.work.push_back({Verb::Dequeue, node, dest, id, offset, 0, add, result,
                               prefetch, read_offset});
    }
    void read_range(NodeId, void*, size_t, size_t, WorkId) {
        throw std::logic_error("unexpected KV read in empty-section test");
    }
    void write(NodeId, const void*, size_t, size_t, WorkId) {
        throw std::logic_error("unexpected KV write in empty-section test");
    }
    void read_word(NodeId dest, uint64_t* result, size_t offset, WorkId id) {
        fabric.work.push_back({Verb::Read, node, dest, id, offset, 0, 0, result});
    }
    bool write_inline(NodeId dest, uint64_t value, size_t offset, WorkId id) {
        fabric.work.push_back({Verb::Write, node, dest, id, offset, 0, value});
        return true;
    }
    void send(NodeId dest, const Message& msg, WorkId id, bool) {
        Work item{Verb::Send, node, dest, id};
        item.message = msg;
        fabric.work.push_back(item);
    }
};

template<Protocol protocol>
struct Trial {
    explicit Trial(bool full_ring = false, uint32_t retry_base_ns = 0)
        : layout(protocol, 2, full_ring), fabric(layout), a{fabric, 2, {}}, b{fabric, 3, {}},
          first(a, 1, 1, layout, retry_base_ns), second(b, 1, 1, layout, retry_base_ns) {}

    Layout layout;
    Fabric fabric;
    Network a, b;
    Client<protocol, Network> first, second;

    void submit_first() { first.submit(0, 0, Clock::now()); }
    void submit_second() { second.submit(0, 0, Clock::now()); }
};

void uncontended_paths() {
    for (const bool full_ring : {false, true}) {
        Trial<Protocol::DecLock> cql(full_ring);
        cql.submit_first();
        cql.fabric.execute(2, Verb::Faa);
        cql.fabric.deliver(2, CompletionKind::FetchAdd, cql.first);
        const auto& release = cql.fabric.work.front();
        const size_t expected_offset = full_ring ? cql.layout.entry(0, 0) : cql.layout.entry(0, 1);
        expect(release.verb == Verb::Dequeue && release.read_offset == expected_offset,
               "CQL did not prefetch the expected slot");
        cql.fabric.execute(2, Verb::Dequeue);
        cql.fabric.deliver(2, CompletionKind::Read, cql.first);
        const auto fc = cql.first.counters();
        expect(cql.first.finished().size() == 1 && fc.faa == 2 && fc.reads == 1 &&
               fc.read_bytes == (full_ring ? 16 : 8) && !fc.writes && !fc.peer_sends,
               "incorrect uncontended CQL verbs");
    }

    Trial<Protocol::ShiftLock> shift(false, 1000);
    shift.submit_first();
    for (int i = 0; i < 2; ++i) {
        shift.fabric.execute(2, Verb::Cas);
        shift.fabric.deliver(2, CompletionKind::CompareSwap, shift.first);
    }
    const auto sc = shift.first.counters();
    expect(shift.first.finished().size() == 1 && sc.cas == 2 &&
           !sc.enqueue_retries && !sc.peer_sends, "incorrect uncontended ShiftLock verbs");
}

void cql_delayed_publication() {
    Trial<Protocol::DecLock> t;
    auto& f = t.fabric;
    f.at(t.layout.header(0)) = uint64_t{2} << kRouteBits;
    f.at(t.layout.entry(0, 3)) = (uint64_t{1} << kRouteBits) | (uint64_t{3} << 8);

    t.submit_first();
    f.execute(2, Verb::Faa);
    f.deliver(2, CompletionKind::FetchAdd, t.first);
    t.submit_second();
    f.execute(3, Verb::Faa);
    f.deliver(3, CompletionKind::FetchAdd, t.second);
    f.execute(2, Verb::Dequeue);
    f.deliver(2, CompletionKind::Read, t.first);
    expect(t.first.counters().refetches == 1 && !f.pending(2, Verb::Send),
           "old CQL slot was mistaken for the successor");
    f.execute(2, Verb::Read);
    f.deliver(2, CompletionKind::Read, t.first);
    expect(t.first.counters().refetches == 2, "unpublished CQL slot was not refetched");
    f.execute(3, Verb::Write);
    f.execute(2, Verb::Read);
    f.deliver(2, CompletionKind::Read, t.first);
    f.execute(2, Verb::Send);
    f.deliver(3, CompletionKind::Receive, t.second);
    expect(!f.pending(3, Verb::Dequeue), "CQL worker reused its slot before the publish CQE");
    f.deliver(3, CompletionKind::Write, t.second);
    f.execute(3, Verb::Dequeue);
    f.deliver(3, CompletionKind::Read, t.second);
    expect(t.first.finished().size() == 1 && t.second.finished().size() == 1 &&
           f.at(t.layout.header(0)) == (uint64_t{4} << kRouteBits),
           "CQL failed to transfer and drain");
}

void shift_delayed_successor(bool notify_early, uint32_t retry_base_ns) {
    Trial<Protocol::ShiftLock> t(false, retry_base_ns);
    auto& f = t.fabric;
    t.submit_first();
    f.execute(2, Verb::Cas);
    if (!notify_early) f.deliver(2, CompletionKind::CompareSwap, t.first);

    t.submit_second();
    const auto before_failure = Clock::now();
    f.execute(3, Verb::Cas);
    f.deliver(3, CompletionKind::CompareSwap, t.second);
    if (retry_base_ns) {
        t.second.progress_retries(before_failure);
        expect(!f.pending(3, Verb::Cas), "paced retry posted before the deadline");
        t.second.progress_retries(Clock::now() + std::chrono::milliseconds(1));
    }
    expect(f.pending(3, Verb::Cas) && f.work.back().verb == Verb::Cas && f.work.back().expected == f.at(t.layout.header(0)),
           "retry did not reuse the returned tail");
    f.execute(3, Verb::Cas);
    f.deliver(3, CompletionKind::CompareSwap, t.second);
    expect(t.second.counters().enqueue_retries == 1, "missing ShiftLock CAS retry");

    if (!notify_early) {
        f.execute(2, Verb::Cas);
        f.deliver(2, CompletionKind::CompareSwap, t.first);
        expect(t.first.counters().clear_misses == 1 && t.first.finished().empty(),
               "ShiftLock owner did not wait for delayed Successor");
    }
    f.execute(3, Verb::Send);
    f.deliver(2, CompletionKind::Receive, t.first);
    if (notify_early) {
        expect(!f.pending(2, Verb::Send), "ShiftLock granted before acquiring");
        f.deliver(2, CompletionKind::CompareSwap, t.first);
        expect(!f.pending(2, Verb::Cas), "known successor triggered a tail-clear CAS");
    }
    f.execute(2, Verb::Send);
    f.deliver(3, CompletionKind::Receive, t.second);
    f.execute(3, Verb::Cas);
    f.deliver(3, CompletionKind::CompareSwap, t.second);
    expect(t.first.finished().size() == 1 && t.second.finished().size() == 1 &&
           f.at(t.layout.header(0)) == 0, "ShiftLock failed to transfer and drain");
}
} // namespace

int main() {
    uncontended_paths();
    cql_delayed_publication();
    shift_delayed_successor(false, 0);
    shift_delayed_successor(false, 1000);
    shift_delayed_successor(true, 1000);
}
