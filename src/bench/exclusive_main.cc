#include "lock/bench/exclusive_baselines.h"
#include "lock/bench/latency_samples.h"
#include "lock/bench/workload.h"
#include "lock/config.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <limits>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using namespace std::chrono;
using namespace lock;
using namespace lock::exclusive;
using rdma::Completion;
using rdma::CompletionKind;

struct Settings {
    Protocol protocol;
    NodeId memory;
    size_t workers;
    size_t outstanding;
    size_t locks;
    seconds warmup;
    seconds duration;
    seconds timeout;
    std::string distribution;
    uint32_t distribution_id;
    uint64_t seed;
    uint64_t sample_capacity;
    bool full_ring_prefetch;
    uint32_t retry_base_ns;
    uint8_t read_atomic_depth;

    size_t slots() const { return workers * outstanding; }
};

uint64_t bounded(const Options& opt, const std::string& key,
                 uint64_t fallback, uint64_t min, uint64_t max) {
    const auto value = opt.number(key, fallback);
    if (value < min || value > max)
        throw std::invalid_argument("invalid --" + key);
    return value;
}

template<class Handle, class Done>
void wait_control(rdma::Transport& net, Clock::time_point deadline, Handle handle, Done done) {
    std::vector<Completion> batch;
    batch.reserve(64);
    while (!done()) {
        if (Clock::now() >= deadline)
            throw std::runtime_error("exclusive benchmark barrier timed out");
        net.poll_into(batch);
        for (const auto& c : batch) handle(c);
        if (batch.empty()) std::this_thread::sleep_for(microseconds(100));
    }
}

Message ready_message(NodeId self, const Settings& settings) {
    Message ready = message(Kind::Ready, self);
    ready.flags = static_cast<uint32_t>(settings.protocol) |
                  (settings.full_ring_prefetch ? 1u << 7 : 0) |
                  (settings.retry_base_ns << 8);
    ready.position = settings.locks;
    ready.value = settings.workers;
    ready.request = settings.outstanding;
    ready.lock_id = settings.warmup.count();
    ready.deadline_ns = duration_cast<nanoseconds>(settings.duration).count();
    ready.lane = settings.distribution_id;
    ready.other = settings.seed;
    return ready;
}

void run_memory(rdma::Transport& net, const Settings& settings,
                const std::vector<rdma::Peer>& peers) {
    std::array<bool, 256> is_client{};
    for (const auto& peer : peers)
        is_client[peer.id] = peer.id != net.self();
    const auto clients = peers.size() - 1;
    const auto reference = ready_message(net.self(), settings);

    const auto receive_from_all = [&](Kind expected, seconds timeout) {
        std::array<bool, 256> received{};
        size_t count = 0;
        wait_control(net, Clock::now() + timeout, [&](const Completion& c) {
            if (c.kind == CompletionKind::Send) return;
            const auto& m = c.message;
            if (c.kind != CompletionKind::Receive || m.sender != c.peer ||
                !is_client[c.peer] || received[c.peer] || message_kind(m) != expected)
                throw std::runtime_error("unexpected memory-node barrier message");
            if (expected == Kind::Ready &&
                (m.flags != reference.flags || m.position != reference.position ||
                 m.value != reference.value || m.request != reference.request ||
                 m.lock_id != reference.lock_id || m.deadline_ns != reference.deadline_ns ||
                 m.lane != reference.lane || m.other != reference.other))
                throw std::runtime_error("exclusive benchmark options disagree across nodes");
            received[c.peer] = true;
            ++count;
        }, [&] { return count == clients; });
    };

    receive_from_all(Kind::Ready, settings.timeout);
    for (const auto& peer : peers)
        if (is_client[peer.id]) net.send(peer.id, message(Kind::Start, net.self()));
    receive_from_all(Kind::Stop, settings.warmup + settings.duration + 2 * settings.timeout);

    constexpr WorkId done_id = 1;
    for (const auto& peer : peers)
        if (is_client[peer.id]) net.send(peer.id, message(Kind::Stop, net.self()), done_id);
    size_t sent = 0;
    wait_control(net, Clock::now() + settings.timeout, [&](const Completion& c) {
        if (c.kind != CompletionKind::Send)
            throw std::runtime_error("unexpected completion at final barrier");
        if (c.work_id == done_id) ++sent;
    }, [&] { return sent == clients; });
}

void wait_from_memory(rdma::Transport& net, const Settings& settings, Kind expected) {
    bool received = false;
    const auto timeout = expected == Kind::Stop ? 2 * settings.timeout : settings.timeout;
    wait_control(net, Clock::now() + timeout, [&](const Completion& c) {
        if (c.kind == CompletionKind::Send) return;
        if (c.kind != CompletionKind::Receive || c.peer != settings.memory ||
            c.message.sender != settings.memory || received || message_kind(c.message) != expected)
            throw std::runtime_error("unexpected client barrier message");
        received = true;
    }, [&] { return received; });
}

template<Protocol protocol>
void run_client(rdma::Transport& net, const Settings& settings, Layout layout) {
    Client<protocol> engine(net, settings.memory, settings.slots(), layout,
                            settings.retry_base_ns, settings.seed);
    std::vector<LockPicker> pickers;
    pickers.reserve(settings.workers);
    for (size_t i = 0; i < settings.workers; ++i)
        pickers.emplace_back(settings.locks, settings.distribution,
            settings.seed ^ (static_cast<uint64_t>(net.self()) << 32) ^ (i * 0x9e3779b97f4a7c15ULL));
    LatencySamples samples;
    samples.prepare(LatencySamples::capacity_for(settings.duration.count(),
                                                 settings.sample_capacity));
    std::vector<Completion> batch;
    batch.reserve(64);
    net.send(settings.memory, ready_message(net.self(), settings));
    wait_from_memory(net, settings, Kind::Start);

    const auto measurement_start_unix_ns = duration_cast<nanoseconds>(
        system_clock::now().time_since_epoch() + settings.warmup).count();
    const auto begin = Clock::now() + settings.warmup;
    const auto deadline = begin + settings.duration;
    const auto drain_deadline = deadline + settings.timeout;
    const auto submit = [&](size_t slot) {
        const auto id = pickers[slot / settings.outstanding].next();
        engine.submit(slot, id, Clock::now());
    };
    for (size_t slot = 0; slot < settings.slots(); ++slot) submit(slot);

    size_t total_completed = 0;
    uint32_t polls = 0;
    while (engine.active()) {
        net.poll_into(batch);
        for (const auto& c : batch) engine.handle(c);
        engine.drain_local();
        engine.progress_retries();
        for (const auto& done : engine.finished()) {
            // Match Handoff accounting: the entire pair must lie in the measurement window.
            if (done.submitted >= begin && done.released <= deadline)
                samples.record(duration_cast<nanoseconds>(done.acquired - done.submitted).count(),
                               duration_cast<nanoseconds>(done.released - done.submitted).count());
            ++total_completed;
            if (Clock::now() < deadline) submit(done.worker);
        }
        engine.clear_finished();
        if ((++polls & 1023u) == 0 && Clock::now() >= drain_deadline)
            throw std::runtime_error("exclusive lock requests stalled while draining");
    }

    // Wait for every client to drain so peer QPs outlive their final handoffs.
    net.send(settings.memory, message(Kind::Stop, net.self()));
    wait_from_memory(net, settings, Kind::Stop);
    const auto latency = samples.summarize();
    const auto& ops = engine.counters();
    std::cout << "RESULT {\"backend\":\"" << (protocol == Protocol::DecLock ? "declock" : "shiftlock")
              << "\",\"implementation\":\"" << (protocol == Protocol::DecLock ? "declock_cql" : "shiftlock_rc_cas")
              << "\",\"node\":" << net.self() << ",\"workers\":" << settings.workers
              << ",\"outstanding_per_worker\":" << settings.outstanding
              << ",\"locks\":" << settings.locks << ",\"distribution\":\"" << settings.distribution
              << "\",\"critical_section_ops\":0,\"handoff_gc\":0"
              << ",\"seed\":" << settings.seed << ",\"measurement_seconds\":" << settings.duration.count()
              << ",\"measurement_start_unix_ns\":" << measurement_start_unix_ns
              << ",\"latency_sample_capacity\":" << samples.capacity()
              << ",\"completed\":" << samples.size() << ",\"latency_samples\":" << samples.size()
              << ",\"total_completed\":" << total_completed
              << ",\"ring_slots\":" << layout.ring << ",\"lock_bytes\":" << layout.bytes_per_lock()
              << ",\"cql_prefetch\":\""
              << (protocol == Protocol::ShiftLock ? "none" :
                  settings.full_ring_prefetch ? "ring" : "successor") << '"'
              << ",\"shift_retry_base_ns\":" << settings.retry_base_ns
              << ",\"read_atomic_depth\":" << static_cast<unsigned>(settings.read_atomic_depth)
              << ",\"acquire_p50_ns\":" << latency.acquire.p50
              << ",\"acquire_p99_ns\":" << latency.acquire.p99
              << ",\"acquire_p999_ns\":" << latency.acquire.p999
              << ",\"total_p50_ns\":" << latency.total.p50
              << ",\"total_p99_ns\":" << latency.total.p99
              << ",\"total_p999_ns\":" << latency.total.p999
              << ",\"mn_faa\":" << ops.faa << ",\"mn_cas\":" << ops.cas
              << ",\"mn_reads\":" << ops.reads << ",\"mn_read_bytes\":" << ops.read_bytes
              << ",\"mn_writes\":" << ops.writes
              << ",\"cas_enqueue_retries\":" << ops.enqueue_retries
              << ",\"cas_clear_misses\":" << ops.clear_misses
              << ",\"cql_refetches\":" << ops.refetches << ",\"peer_sends\":" << ops.peer_sends
              << ",\"local_notifications\":" << ops.local_notifications << '}' << std::endl;
}

} // namespace

int main(int argc, char** argv) {
    try {
        const lock::Options opt(argc, argv);
        const auto backend = opt.require("backend");
        if (backend != "declock" && backend != "shiftlock")
            throw std::invalid_argument("--backend must be declock or shiftlock");
        const auto distribution = opt.get("distribution", "uniform");
        const uint32_t distribution_id = distribution == "uniform" ? 1 :
                                         distribution == "zipf_0.5" ? 2 :
                                         distribution == "zipf_0.99" ? 3 : 0;
        if (!distribution_id) throw std::invalid_argument("invalid --distribution");

        const auto prefetch = opt.get("cql-prefetch", "successor");
        if (prefetch != "successor" && prefetch != "ring")
            throw std::invalid_argument("--cql-prefetch must be successor or ring");
        if ((backend != "declock" && opt.has("cql-prefetch")) ||
            (backend != "shiftlock" && opt.has("shift-retry-base-ns")))
            throw std::invalid_argument("retry and prefetch options require their matching backend");

        const Settings settings{
            backend == "declock" ? Protocol::DecLock : Protocol::ShiftLock,
            static_cast<NodeId>(bounded(opt, "memory-node", 1, 1, 255)),
            static_cast<size_t>(bounded(opt, "workers", 1, 1, kMaxWorkers)),
            static_cast<size_t>(bounded(opt, "outstanding", 1, 1, kMaxWorkers)),
            static_cast<size_t>(bounded(opt, "locks", 1, 1, 10000000)),
            seconds(bounded(opt, "warmup-seconds", 0, 0, 3600)),
            seconds(bounded(opt, "seconds", 5, 1, 3600)),
            seconds(bounded(opt, "timeout-seconds", 30, 1, 3600)),
            distribution, distribution_id, opt.number("seed", 1),
            opt.number("latency-sample-capacity", 0),
            prefetch == "ring",
            static_cast<uint32_t>(bounded(opt, "shift-retry-base-ns",
                                         backend == "shiftlock" ? 1000 : 0, 0, 1000000)),
            static_cast<uint8_t>(bounded(opt, "read-atomic-depth", 1, 1, 16))
        };
        if (settings.slots() > kMaxWorkers)
            throw std::invalid_argument("workers * outstanding exceeds the exclusive benchmark slot limit");

        rdma::Config cfg;
        cfg.self = static_cast<NodeId>(bounded(opt, "id", 0, 1, 255));
        cfg.peers = rdma::parse_peers(opt.require("peers"));
        cfg.tcp_port = static_cast<uint16_t>(bounded(opt, "port", 18515, 1, 65535));
        cfg.ib_port = static_cast<uint8_t>(bounded(opt, "ib-port", 1, 1, 255));
        cfg.device = opt.get("device", "");
        cfg.atomic_memory_node = settings.memory;
        cfg.read_atomic_depth = settings.read_atomic_depth;
        cfg.receive_depth = static_cast<uint32_t>(std::max<size_t>(128, 2 * settings.slots()));
        const auto has_peer = [&](NodeId id) {
            return std::any_of(cfg.peers.begin(), cfg.peers.end(),
                               [=](const auto& peer) { return peer.id == id; });
        };
        if (cfg.peers.size() < 2 || !has_peer(cfg.self) || !has_peer(settings.memory))
            throw std::invalid_argument("--peers must contain this node, memory and at least one client");

        Layout layout(settings.protocol, settings.slots() * (cfg.peers.size() - 1),
                      settings.full_ring_prefetch);
        // The transport uses the final 16 MiB for local registered scratch.
        constexpr size_t scratch_bytes = 16ULL * 1024 * 1024;
        if (cfg.self == settings.memory) {
            cfg.memory_bytes = 1024 * 1024 * bounded(opt, "memory-mib", 128, 65,
                                                       std::numeric_limits<size_t>::max() >> 20);
            if (layout.header(static_cast<LockId>(settings.locks)) >
                cfg.memory_bytes - scratch_bytes)
                throw std::invalid_argument("lock table does not fit: increase --memory-mib");
        } else if (settings.slots() * layout.scratch_words() * sizeof(uint64_t) > scratch_bytes) {
            throw std::invalid_argument("queue prefetch buffers exceed registered client scratch");
        }

        const auto peers = cfg.peers;
        rdma::Transport net(std::move(cfg));
        net.connect();
        std::cout << "READY node=" << net.self() << std::endl;
        if (net.self() == settings.memory) {
            run_memory(net, settings, peers);
        } else {
            if (layout.header(static_cast<LockId>(settings.locks)) >
                net.remote_memory_bytes(settings.memory) - scratch_bytes)
                throw std::runtime_error("remote lock table does not fit memory registration");
            if (settings.protocol == Protocol::DecLock)
                run_client<Protocol::DecLock>(net, settings, layout);
            else
                run_client<Protocol::ShiftLock>(net, settings, layout);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "ERROR lock_exclusive_bench: " << error.what() << '\n';
        return 1;
    }
}
