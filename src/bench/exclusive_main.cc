#include "lock/bench/exclusive_baselines.h"
#include "lock/bench/latency_samples.h"
#include "lock/bench/workload.h"
#include "lock/config.h"

#include <algorithm>
#include <array>
#include <optional>
#include <charconv>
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
    MemoryShards memory;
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
    unsigned local_cohort_max;
    bool kv;
    KvOptions kv_options;

    size_t slots() const { return workers * outstanding; }
};

uint64_t bounded(const Options& opt, const std::string& key,
                 uint64_t fallback, uint64_t min, uint64_t max) {
    const auto value = opt.number(key, fallback);
    if (value < min || value > max)
        throw std::invalid_argument("invalid --" + key);
    return value;
}

MemoryShards memory_shards(const Options& opt) {
    if (!opt.has("memory-nodes"))
        return MemoryShards({static_cast<NodeId>(bounded(opt, "memory-node", 1, 1, 255))});
    if (opt.has("memory-node"))
        throw std::invalid_argument("use one of --memory-node or --memory-nodes");
    const auto spec = opt.require("memory-nodes");
    if (spec.empty() || spec.front() == ',' || spec.back() == ',' ||
        spec.find(",,") != std::string::npos)
        throw std::invalid_argument("--memory-nodes needs comma-separated node IDs");
    std::vector<NodeId> nodes;
    for (const auto& value : opt.list("memory-nodes")) {
        NodeId id = 0;
        const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), id);
        if (error != std::errc{} || end != value.data() + value.size())
            throw std::invalid_argument("invalid --memory-nodes node ID");
        nodes.push_back(id);
    }
    return MemoryShards(std::move(nodes));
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
    ready.flags = (settings.kv ? 1u << 31 : 0) | static_cast<uint32_t>(settings.protocol) |
                  ((settings.local_cohort_max - 1) << 2) |
                  (settings.full_ring_prefetch ? 1u << 7 : 0) |
                  (settings.retry_base_ns << 8);
    ready.position = settings.locks | (uint64_t{settings.memory.signature()} << 32);
    ready.value = settings.workers;
    ready.request = settings.outstanding;
    ready.lock_id = settings.warmup.count();
    ready.deadline_ns = duration_cast<nanoseconds>(settings.duration).count();
    ready.lane = settings.distribution_id;
    ready.other = settings.seed;
    return ready;
}

void run_coordinator(rdma::Transport& net, const Settings& settings,
                     const std::vector<rdma::Peer>& peers) {
    const auto clients = peers.size() - settings.memory.nodes().size();
    const auto reference = ready_message(net.self(), settings);

    const auto receive_from = [&](Kind expected, size_t participants, seconds timeout) {
        std::array<bool, 256> received{};
        size_t count = 0;
        wait_control(net, Clock::now() + timeout, [&](const Completion& c) {
            if (c.kind == CompletionKind::Send) return;
            const auto& m = c.message;
            if (c.kind != CompletionKind::Receive || m.sender != c.peer ||
                (expected == Kind::Stop && settings.memory.contains(c.peer)) ||
                received[c.peer] || message_kind(m) != expected)
                throw std::runtime_error("unexpected memory-node barrier message");
            if (expected == Kind::Ready &&
                (m.flags != reference.flags || m.position != reference.position ||
                 m.value != reference.value || m.request != reference.request ||
                 m.lock_id != reference.lock_id || m.deadline_ns != reference.deadline_ns ||
                 m.lane != reference.lane || m.other != reference.other))
                throw std::runtime_error("exclusive benchmark options disagree across nodes");
            received[c.peer] = true;
            ++count;
        }, [&] { return count == participants; });
    };

    receive_from(Kind::Ready, peers.size() - 1, settings.timeout);
    for (const auto& peer : peers)
        if (!settings.memory.contains(peer.id)) net.send(peer.id, message(Kind::Start, net.self()));
    receive_from(Kind::Stop, clients, settings.warmup + settings.duration + 2 * settings.timeout);

    constexpr WorkId done_id = 1;
    for (const auto& peer : peers)
        if (peer.id != net.self()) net.send(peer.id, message(Kind::Stop, net.self()), done_id);
    size_t sent = 0;
    wait_control(net, Clock::now() + settings.timeout, [&](const Completion& c) {
        if (c.kind != CompletionKind::Send)
            throw std::runtime_error("unexpected completion at final barrier");
        if (c.work_id == done_id) ++sent;
    }, [&] { return sent == peers.size() - 1; });
}

void wait_from_coordinator(rdma::Transport& net, NodeId coordinator, Kind expected,
                           seconds timeout) {
    bool received = false;
    wait_control(net, Clock::now() + timeout, [&](const Completion& c) {
        if (c.kind == CompletionKind::Send) return;
        if (c.kind != CompletionKind::Receive || c.peer != coordinator ||
            c.message.sender != coordinator || received || message_kind(c.message) != expected)
            throw std::runtime_error("unexpected client barrier message");
        received = true;
    }, [&] { return received; });
}

template<Protocol protocol, bool use_local_cohort>
void run_client(rdma::Transport& net, const Settings& settings, Layout layout) {
    std::optional<FrontierKv> kv;
    if (settings.kv) kv.emplace(net, settings.locks, settings.memory.nodes(), settings.slots(), settings.seed, settings.kv_options);
    Client<protocol, rdma::Transport, use_local_cohort> engine(
        net, settings.memory, settings.slots(), layout, settings.retry_base_ns,
        settings.seed, settings.locks, settings.local_cohort_max, kv ? &*kv : nullptr);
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
    const auto coordinator = settings.memory.coordinator();
    net.send(coordinator, ready_message(net.self(), settings));
    wait_from_coordinator(net, coordinator, Kind::Start, settings.timeout);

    const auto measurement_start_unix_ns = duration_cast<nanoseconds>(
        system_clock::now().time_since_epoch() + settings.warmup).count();
    const auto begin = Clock::now() + settings.warmup;
    const auto deadline = begin + settings.duration;
    const auto drain_deadline = deadline + settings.timeout;
    const auto submit = [&](size_t slot) {
        auto& picker = pickers[slot / settings.outstanding];
        const auto id = picker.next();
        engine.submit(slot, id, Clock::now(), picker.trace_get());
    };
    for (size_t slot = 0; slot < settings.slots(); ++slot) submit(slot);

    size_t total_completed = 0;
    size_t gets = 0, sets = 0;
    size_t local_pairs = 0;
    std::array<size_t, 256> pairs_by_memory{};
    uint32_t polls = 0;
    while (engine.active()) {
        net.poll_into(batch);
        for (const auto& c : batch) engine.handle(c);
        engine.drain_local();
        engine.progress_retries();
        for (const auto& done : engine.finished()) {
            // Match Handoff accounting: the entire pair must lie in the measurement window.
            if (done.submitted >= begin && done.released <= deadline) {
                samples.record(duration_cast<nanoseconds>(done.acquired - done.submitted).count(),
                               duration_cast<nanoseconds>(done.released - done.submitted).count());
                if (kv) (kv->finished_get(done.worker) ? gets : sets)++;
                ++pairs_by_memory[done.memory];
                if constexpr (use_local_cohort) local_pairs += done.local;
            }
            ++total_completed;
            if (Clock::now() < deadline) submit(done.worker);
        }
        engine.clear_finished();
        if ((++polls & 1023u) == 0 && Clock::now() >= drain_deadline)
            throw std::runtime_error("exclusive lock requests stalled while draining");
    }

    // Wait for every client to drain so peer QPs outlive their final handoffs.
    net.send(coordinator, message(Kind::Stop, net.self()));
    wait_from_coordinator(net, coordinator, Kind::Stop, 2 * settings.timeout);
    const auto latency = samples.summarize();
    if (kTwitterLayout) samples.print_total_histogram();
    const auto& ops = engine.counters();
    std::cout << "RESULT {\"backend\":\"" << (protocol == Protocol::DecLock ? "declock" : "shiftlock")
              << "\",\"implementation\":\"" << (protocol == Protocol::DecLock ? "declock_cql" : "shiftlock_rc_cas")
              << "\",\"node\":" << net.self() << ",\"workers\":" << settings.workers
              << ",\"outstanding_per_worker\":" << settings.outstanding
              << ",\"locks\":" << settings.locks << ",\"distribution\":\"" << settings.distribution
              << "\",\"critical_section_ops\":" << settings.kv << ",\"handoff_gc\":0"
              << ",\"gets\":" << gets << ",\"sets\":" << sets
              << ",\"key_bytes\":" << (kv ? settings.kv_options.key_bytes : 0) << ",\"value_bytes\":" << (kv ? settings.kv_options.value_bytes : 0)
              << ",\"kv_get_percent\":" << (kv ? settings.kv_options.get_percent : 0)
              << ",\"seed\":" << settings.seed << ",\"measurement_seconds\":" << settings.duration.count()
              << ",\"measurement_start_unix_ns\":" << measurement_start_unix_ns
              << ",\"latency_sample_capacity\":" << samples.capacity()
              << ",\"completed\":" << samples.size() << ",\"latency_samples\":" << samples.size()
              << ",\"total_completed\":" << total_completed
              << ",\"local_cohort_max\":" << settings.local_cohort_max
              << ",\"local_pairs\":" << local_pairs
              << ",\"local_pairs_total\":" << ops.local_pairs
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
              << ",\"local_notifications\":" << ops.local_notifications << ",\"memory_nodes\":[";
    const auto& nodes = settings.memory.nodes();
    for (size_t i = 0; i < nodes.size(); ++i)
        std::cout << (i ? "," : "") << nodes[i];
    std::cout << "],\"completed_by_shard\":[";
    for (size_t i = 0; i < nodes.size(); ++i)
        std::cout << (i ? "," : "") << pairs_by_memory[nodes[i]];
    std::cout << "]}" << std::endl;
}

template<Protocol protocol>
void run_protocol(rdma::Transport& net, const Settings& settings, Layout layout) {
    if (settings.local_cohort_max > 1)
        run_client<protocol, true>(net, settings, layout);
    else
        run_client<protocol, false>(net, settings, layout);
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
                                         distribution == "zipf_0.99" ? 3 :
                                         distribution == "twitter14" ? 14 : distribution == "twitter53" ? 53 : 0;
        if (!distribution_id) throw std::invalid_argument("invalid --distribution");

        const auto prefetch = opt.get("cql-prefetch", "successor");
        if (prefetch != "successor" && prefetch != "ring")
            throw std::invalid_argument("--cql-prefetch must be successor or ring");
        if ((backend != "declock" && opt.has("cql-prefetch")) ||
            (backend != "shiftlock" && opt.has("shift-retry-base-ns")))
            throw std::invalid_argument("retry and prefetch options require their matching backend");

        const Settings settings{
            backend == "declock" ? Protocol::DecLock : Protocol::ShiftLock,
            memory_shards(opt),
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
            static_cast<uint8_t>(bounded(opt, "read-atomic-depth", 1, 1, 16)),
            static_cast<unsigned>(bounded(opt, "local-cohort-max", 1, 1, kMaxLocalCohort)), (bounded(opt, "kv", 0, 0, 1) || opt.has("kv-get-percent")),
            KvOptions::parse(opt)
        };
        if (settings.slots() > kMaxWorkers)
            throw std::invalid_argument("workers * outstanding exceeds the exclusive benchmark slot limit");

        rdma::Config cfg;
        cfg.self = static_cast<NodeId>(bounded(opt, "id", 0, 1, 255));
        cfg.peers = rdma::parse_peers(opt.require("peers"));
        cfg.tcp_port = static_cast<uint16_t>(bounded(opt, "port", 18515, 1, 65535));
        cfg.ib_port = static_cast<uint8_t>(bounded(opt, "ib-port", 1, 1, 255));
        cfg.device = opt.get("device", "");
        cfg.atomic_memory_nodes = settings.memory.nodes();
        cfg.verify_depth = settings.kv;
        cfg.read_atomic_depth = settings.read_atomic_depth;
        cfg.receive_depth = static_cast<uint32_t>(std::max<size_t>(128, 2 * settings.slots()));
        const auto has_peer = [&](NodeId id) {
            return std::any_of(cfg.peers.begin(), cfg.peers.end(),
                               [=](const auto& peer) { return peer.id == id; });
        };
        const auto& memory = settings.memory.nodes();
        if (cfg.peers.size() <= memory.size() || !has_peer(cfg.self) ||
            !std::all_of(memory.begin(), memory.end(), has_peer))
            throw std::invalid_argument("--peers must contain this node, all memory nodes and a client");

        const auto clients = cfg.peers.size() - memory.size();
        Layout layout(settings.protocol, settings.slots() * clients, settings.full_ring_prefetch);
        const auto table_end = [&](size_t shard) {
            return layout.header(static_cast<LockId>(settings.memory.lock_count(settings.locks, shard)));
        };
        // The transport uses the final 16 MiB for local registered scratch.
        constexpr size_t scratch_bytes = 16ULL * 1024 * 1024;
        const auto shard = std::find(memory.begin(), memory.end(), cfg.self);
        if (shard != memory.end()) {
            cfg.memory_bytes = 1024 * 1024 * bounded(opt, "memory-mib", 128, 65,
                                                       std::numeric_limits<size_t>::max() >> 20);
            if (table_end(shard - memory.begin()) > cfg.memory_bytes - rdma::kv_reserve(cfg.memory_bytes) - scratch_bytes)
                throw std::invalid_argument("lock table does not fit: increase --memory-mib");
        } else if (settings.slots() * layout.scratch_words() * sizeof(uint64_t) > scratch_bytes) {
            throw std::invalid_argument("queue prefetch buffers exceed registered client scratch");
        }

        const auto peers = cfg.peers;
        rdma::Transport net(std::move(cfg));
        if (settings.kv && shard != memory.end())
            FrontierKv::initialize(net, settings.locks, shard - memory.begin(), memory.size(), settings.kv_options);
        net.connect();
        std::cout << "READY node=" << net.self() << std::endl;
        const auto coordinator = settings.memory.coordinator();
        if (net.self() == coordinator) {
            run_coordinator(net, settings, peers);
        } else if (shard != memory.end()) {
            net.send(coordinator, ready_message(net.self(), settings));
            wait_from_coordinator(net, coordinator, Kind::Stop,
                                  settings.warmup + settings.duration + 3 * settings.timeout);
        } else {
            for (size_t i = 0; i < memory.size(); ++i)
                if (table_end(i) > net.remote_memory_bytes(memory[i]) - rdma::kv_reserve(net.remote_memory_bytes(memory[i])) - scratch_bytes)
                    throw std::runtime_error("remote lock shard does not fit memory registration");
            if (settings.protocol == Protocol::DecLock)
                run_protocol<Protocol::DecLock>(net, settings, layout);
            else
                run_protocol<Protocol::ShiftLock>(net, settings, layout);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "ERROR lock_exclusive_bench: " << error.what() << '\n';
        return 1;
    }
}
