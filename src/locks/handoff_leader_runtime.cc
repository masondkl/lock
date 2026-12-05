#include "lock/locks/handoff_leader_runtime.h"
#include "lock/locks/handoff_layout.h"
#include "lock/locks/handoff_retirement_scanner.h"
#include "lock/locks/handoff_state.h"
#include "lock/locks/mu_compact_log.h"
#include "lock/locks/mu_encoding.h"
#include "lock/locks/spsc_queue.h"
#include "lock/locks/lane_layout.h"
#include "lock/locks/leader_response_batch.h"
#include <array>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <thread>
#include <pthread.h>
#include <vector>

namespace lock {
namespace {
using Clock = std::chrono::steady_clock;
std::mutex profile_output_mutex;
struct Shared {
    SpscQueue<Message> requests;
    SpscQueue<Action> responses;
    std::atomic<uint64_t> acquire_rx{0}, responses_sent{0}, send_cqe{0};
    std::atomic<bool> stopped{false}, failed{false};
    std::atomic<bool> failure_claimed{false};
    std::exception_ptr failure;
    void report_failure(std::exception_ptr error) {
        bool expected = false;
        if (failure_claimed.compare_exchange_strong(
                expected, true, std::memory_order_acq_rel)) {
            failure = error;
            failed.store(true, std::memory_order_release);
        }
    }
};
struct JoinWorkers {
    std::vector<std::unique_ptr<Shared>>& lanes;
    std::vector<std::thread>& workers;
    ~JoinWorkers() {
        for (auto& lane : lanes)
            lane->stopped.store(true, std::memory_order_release);
        for (auto& worker : workers)
            if (worker.joinable()) worker.join();
    }
};
void submit_action(Shared& s, const Action& action) {
    if (!s.responses.try_push(action))
        throw std::runtime_error("handoff response queue capacity exceeded");
}
void replication_loop(Shared& s, rdma::Transport& net,
                      const std::vector<NodeId>& replicas,
                      size_t lock_count, size_t prepared_window,
                      size_t window, bool profile,
                      size_t lane, size_t lane_count, size_t replication_batch, bool gc,
                      HandoffDeadline deadline, bool promoted, uint64_t recovered, HandoffOptimizations optimizations) {
    pthread_setname_np(pthread_self(), ("lock-repl-" + std::to_string(lane)).c_str());
    try {
        const bool fixed = deadline.enabled();
        const bool coalesce = fixed && optimizations.coalesce_frontiers;
        const size_t publication_limit = coalesce ? 2 * replication_batch : replication_batch;
        const size_t capacity = handoff_log_capacity(net.memory_bytes(), fixed, lane_count);
        MuCompactLog log(net, replicas, window, capacity, lane, lane_count,
                         deadline, recovered, promoted ? replicas.front() : 0, publication_limit);
        HandoffState state(lock_count, prepared_window, gc, deadline, optimizations.retirement_helper);
        std::deque<Message> append_pending;
        std::vector<rdma::Completion> cqes;
        cqes.reserve(64);
        auto profile_start = Clock::now();
        uint64_t loops = 0, commits = 0, write_cqe = 0, retire_reads = 0;
        uint64_t emitted = 0, replication_batches = 0, published_entries = 0;
        size_t max_inflight = 0, max_pending = 0;
        // The sidecar marker region is contiguous; compute its base once
        // rather than checking offset arithmetic for every DMA-visible load.
        auto* marker_base = static_cast<uint64_t*>(net.at(
            handoff_marker_offset(net.memory_bytes(), 0, fixed, lane_count),
            capacity * sizeof(uint64_t)));
        const std::function<uint64_t(uint64_t)> read_marker =
            [&](uint64_t slot) {
                ++retire_reads;
                if (slot >= capacity)
                    throw std::out_of_range("handoff marker slot out of range");
                return std::atomic_ref<uint64_t>(marker_base[slot])
                    .load(std::memory_order_acquire);
            };
        const HandoffState::WriteMarker write_marker = [&](uint64_t slot, RequestId id) {
            std::atomic_ref<uint64_t>(marker_base[slot]).store(id, std::memory_order_release);
        };
        // Expiration-marker copies use their own CQE token and credit budget.
        constexpr WorkId expiry_copy = 1ULL << 47;
        struct Copies {
            NodeId peer;
            std::deque<std::pair<uint64_t, RequestId>> pending;
            size_t inflight = 0;
        };
        std::vector<Copies> copies;
        if (fixed)
            for (NodeId peer : replicas)
                if (peer != net.self() && !net.replication_peer_failed(peer, lane))
                    copies.push_back({peer, {}, 0});
        auto publish_retirement = [&](HandoffStep&& step) {
            for (auto& copy : copies)
                if (!net.replication_peer_failed(copy.peer, lane))
                    copy.pending.insert(copy.pending.end(), step.expired.begin(), step.expired.end());
            for (const auto& action : step.actions) {
                submit_action(s, action);
                ++emitted;
            }
            for (const auto& cmd : step.append)
                append_pending.push_back(cmd);
        };
        // Never spin across the entire active-lock set on every empty-CQ
        // iteration. Poll periodically for releases with no new commits,
        // and check only the relevant lock before assigning a successor.
        constexpr auto kRetirementScanPeriod = std::chrono::microseconds(32);
        auto next_retirement_scan = Clock::now() + kRetirementScanPeriod;
        std::optional<HandoffRetirementScanner> scanner;
        std::jthread scan_worker;
        if (optimizations.retirement_helper) {
            scanner.emplace(lock_count, lane, lane_count);
            scan_worker = std::jthread([&](std::stop_token stop) {
                pthread_setname_np(pthread_self(), ("lock-scan-" + std::to_string(lane)).c_str());
                try {
                    auto next_scan = Clock::now();
                    while (!stop.stop_requested()) {
                        if (Clock::now() < next_scan) continue;
                        scanner->scan({marker_base, capacity}, HandoffDeadline::now());
                        next_scan = Clock::now() + kRetirementScanPeriod;
                    }
                } catch (...) {
                    s.report_failure(std::current_exception());
                }
            });
        }
        std::array<Message, MuCompactLog::max_publication> batch;
        constexpr auto kFrontierFlushDelay = std::chrono::microseconds(2);
        std::optional<Clock::time_point> flush_at;
        while (!s.stopped.load(std::memory_order_acquire)) {
            net.poll_replication_into(cqes, 64, lane);
            for (const auto& c : cqes) {
                if (c.kind == rdma::CompletionKind::PeerFailed && fixed) {
                    log.on_peer_failed(c.peer);
                    continue;
                }
                if (c.kind == rdma::CompletionKind::Write && c.work_id == expiry_copy && fixed) {
                    auto it = std::find_if(copies.begin(), copies.end(),
                                           [&](const auto& p) { return p.peer == c.peer; });
                    if (it == copies.end() || !it->inflight)
                        throw std::runtime_error("unexpected expiration marker completion");
                    --it->inflight;
                    continue;
                }
                if (c.kind != rdma::CompletionKind::Write)
                    throw std::runtime_error("unexpected handoff replication CQE");
                log.on_write_complete(c.peer, c.work_id);
                ++write_cqe;
            }

            // Markers are written one-sidedly by clients and do not generate
            // a leader CQE. Periodic scans guarantee eventual retirement even
            // if no further acquisition or replication completion arrives.
            const auto now = Clock::now();
            if (now >= next_retirement_scan) {
                if (fixed) {
                    for (NodeId peer : replicas)
                        if (peer != net.self() && net.replication_peer_failed(peer, lane))
                            log.on_peer_failed(peer);
                    if (const auto isolated = log.isolate_stalled_follower(now))
                        std::cout << "HANDOFF_FOLLOWER_ISOLATED leader=" << net.self()
                                  << " follower=" << *isolated << " lane=" << lane << std::endl;
                }
                if (!scanner)
                    publish_retirement(state.retire(read_marker, fixed ? HandoffDeadline::now() : 0, write_marker));
                // Space complete scans apart even if a scan itself is costly.
                next_retirement_scan = Clock::now() + kRetirementScanPeriod;
            }
            if (scanner) {
                LockId key;
                for (size_t handled = 0; handled < 64 && scanner->try_pop(key); ++handled) {
                    publish_retirement(state.retire_lock(key, read_marker, HandoffDeadline::now(), write_marker));
                    scanner->watch(key, state.retirement_watch(key));
                    scanner->done(key);
                }
            }

            // Preserve the retirement-first optimization without repeatedly
            // scanning unrelated active locks. This targeted check is done
            // before each new commit gets assigned its immediate predecessor.
            while (auto committed = log.next_committed()) {
                publish_retirement(state.retire_lock(
                    committed->command.lock_id, read_marker, fixed ? HandoffDeadline::now() : 0, write_marker));
                ++commits;
                for (const auto& action : state.committed(*committed)) {
                    submit_action(s, action);
                    ++emitted;
                }
                if (scanner)
                    scanner->watch(committed->command.lock_id, state.retirement_watch(committed->command.lock_id));
            }

            Message request{};
            // This thread exclusively owns the per-lock queue and reservation
            // state. Client receives never mutate those structures directly.
            size_t admitted = 0;
            while (admitted++ < 64 && s.requests.try_pop(request)) {
                if (lock_lane(request.lock_id, lane_count) != lane)
                    throw std::runtime_error("handoff request routed to wrong lane");
                auto step = state.admit(request);
                for (const auto& cmd : step.append)
                    append_pending.push_back(cmd);
            }

            max_pending = std::max(max_pending, append_pending.size() +
                                                 s.requests.size());
            // Contiguous payload writes share one frontier. Start the timer
            // at the first ready request, even when short of SQ credit.
            // A full publication or commit window bypasses the timer.
            if (coalesce && !append_pending.empty() && !flush_at)
                flush_at = Clock::now() + kFrontierFlushDelay;
            while (!append_pending.empty()) {
                const size_t available = log.available();
                const size_t count = std::min(available, append_pending.size());
                if (!count) break;
                if (flush_at && count < available && Clock::now() < *flush_at) break;
                for (size_t i = 0; i < count; ++i) {
                    batch[i] = append_pending.front();
                    append_pending.pop_front();
                }
                log.append_batch({batch.data(), count});
                if (profile) {
                    ++replication_batches;
                    published_entries += count;
                }
            }
            if (append_pending.empty()) flush_at.reset();
            for (auto& copy : copies) {
                while (!copy.pending.empty() && copy.inflight < MuCompactLog::expiry_write_credits &&
                       !net.replication_peer_failed(copy.peer, lane)) {
                    const auto [slot, id] = copy.pending.front();
                    try {
                        net.write_inline(copy.peer, id,
                            handoff_marker_offset(net.memory_bytes(), slot, true, lane_count), expiry_copy, true, lane);
                    } catch (const rdma::PeerUnavailable&) {
                        log.on_peer_failed(copy.peer);
                        break;
                    }
                    ++copy.inflight;
                    copy.pending.pop_front();
                }
                if (net.replication_peer_failed(copy.peer, lane)) copy.pending.clear();
            }
            max_inflight = std::max(max_inflight, log.inflight());

            if (profile && ((++loops & 4095ULL) == 0)) {
                const auto now = Clock::now();
                const double elapsed =
                    std::chrono::duration<double>(now - profile_start).count();
                if (elapsed >= 1.0) {
                    const auto received = s.acquire_rx.exchange(0);
                    const auto sent = s.responses_sent.exchange(0);
                    const auto sends = s.send_cqe.exchange(0);
                    if (received || commits) {
                        std::lock_guard<std::mutex> output_lock(profile_output_mutex);
                        std::cout << "HANDOFF_PROFILE"
                                  << " lane=" << lane
                                  << " seconds=" << elapsed
                                  << " acquire_rx=" << received
                                  << " commits=" << commits
                                  << " replication_batches=" << replication_batches
                                  << " published_entries=" << published_entries
                                  << " replication_write_cqe=" << write_cqe
                                  << " send_cqe=" << sends
                                  << " responses_sent=" << sent
                                  << " actions_enqueued=" << emitted
                                  << " marker_reads=" << retire_reads
                                  << " max_inflight=" << max_inflight
                                  << " window=" << window
                                  << " max_pending=" << max_pending
                                  << std::endl;
                    }
                    profile_start = now;
                    commits = write_cqe = retire_reads = emitted = replication_batches = published_entries = 0;
                    max_inflight = max_pending = 0;
                }
            }
        }
    } catch (...) {
        s.report_failure(std::current_exception());
    }
}
} // namespace

void handoff_communication_loop(
    Shared& s, const std::vector<std::unique_ptr<Shared>>& lanes,
    rdma::Transport& net, NodeId self,
    const std::vector<NodeId>& clients, size_t lock_count,
    bool profile, size_t lane, size_t lane_count,
    std::atomic<bool>& started, size_t communication_batch, bool gc, bool fixed, bool batch_release_acks) {
    pthread_setname_np(pthread_self(), ("lock-comm-" + std::to_string(lane)).c_str());
    // Each worker owns client-facing QPs and CQ for exactly one lane.
    // Only lane zero runs Ready/Stop barriers.
    std::vector<rdma::Completion> completions;
    completions.reserve(64);
    std::set<NodeId> ready, finished;
    LeaderResponseBatch responses(net, self, clients, lane, lane_count, communication_batch, gc, fixed,
                                  batch_release_acks);
    while (!s.stopped.load(std::memory_order_acquire)) {
        if (lane == 0) {
            for (const auto& shard : lanes)
                if (shard->failed.load(std::memory_order_acquire))
                    std::rethrow_exception(shard->failure);
        }
        net.poll_communication_into(completions, 64, lane);
        for (const auto& c : completions) {
            if (fixed && c.kind == rdma::CompletionKind::PeerFailed) continue;
            if (c.kind == rdma::CompletionKind::Send) {
                responses.completed(c.peer, c.work_id);
                if (profile) s.send_cqe.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            if (c.kind != rdma::CompletionKind::Receive || c.lane != lane)
                throw std::runtime_error("handoff receive on wrong communication lane");
            const Message& m = c.message;
            if (m.sender != c.peer)
                throw std::runtime_error("handoff client sender mismatch");
            const Kind kind = message_kind(m);
            if (kind == Kind::Ready && lane == 0 &&
                !started.load(std::memory_order_acquire)) {
                if (std::find(clients.begin(), clients.end(), c.peer) == clients.end() ||
                    !ready.insert(c.peer).second)
                    throw std::runtime_error("invalid handoff readiness");
                if (ready.size() == clients.size()) {
                    started.store(true, std::memory_order_release);
                    for (NodeId id : clients)
                        net.send(id, message(Kind::Ready, self), 0, true, 0);
                    if (fixed) std::cout << "HANDOFF_SERVICE_STARTED" << std::endl;
                }
            } else if (kind == Kind::Stop && lane == 0 &&
                       started.load(std::memory_order_acquire)) {
                if (std::find(clients.begin(), clients.end(), c.peer) == clients.end() ||
                    !finished.insert(c.peer).second)
                    throw std::runtime_error("invalid handoff shutdown");
                if (fixed) {
                    try {
                        net.send(c.peer, message(Kind::Stop, self));
                    } catch (const rdma::PeerUnavailable&) {
                        // Retirement ACKs have already drained this client's continuations.
                    }
                } else if (finished.size() == clients.size()) {
                    for (NodeId id : clients)
                        net.send(id, message(Kind::Stop, self), 0, true, 0);
                }
            } else if ((kind == Kind::Acquire) &&
                       started.load(std::memory_order_acquire)) {
                if (std::find(clients.begin(), clients.end(), c.peer) == clients.end() ||
                    request_node(m.request) != c.peer || m.lock_id >= lock_count ||
                    lock_lane(m.lock_id, lane_count) != lane)
                    throw std::runtime_error("handoff mutation routed to wrong lane");
                (void)pack_mu_command(m);
                if (fixed && !m.deadline_ns)
                    throw std::runtime_error("acquisition without a fixed deadline");
                if (!s.requests.try_push(m))
                    throw std::runtime_error("handoff lane request queue capacity exceeded");
                if (profile) s.acquire_rx.fetch_add(1, std::memory_order_relaxed);
            } else {
                throw std::runtime_error("unexpected handoff lane message");
            }
        }
        const size_t sent = responses.drain(s.responses);
        if (profile && sent)
            s.responses_sent.fetch_add(sent, std::memory_order_relaxed);
    }
}

void run_handoff_leader(rdma::Transport& net, NodeId self,
                   const std::vector<NodeId>& replicas,
                   const std::vector<NodeId>& clients,
                        size_t lock_count, size_t prepared_window,
                        size_t inflight_window, bool profile,
                        size_t lane_count, size_t replication_batch,
                        size_t communication_batch, bool gc, HandoffDeadline deadline,
                        bool promoted, const std::vector<uint64_t>& recovered, HandoffOptimizations optimizations) {
    if (promoted && recovered.size() != lane_count)
        throw std::invalid_argument("missing recovered lane prefixes");
    if (!replication_batch || replication_batch > MuCompactLog::max_batch ||
        !communication_batch || communication_batch > LeaderResponseBatch::drain_limit)
        throw std::invalid_argument("invalid leader batch size");
    if (lane_count < 1 || lane_count > 8)
        throw std::invalid_argument("invalid handoff lane count");
    std::vector<std::unique_ptr<Shared>> lanes;
    std::vector<std::thread> workers;
    lanes.reserve(lane_count);
    workers.reserve(2 * lane_count - 1);
    for (size_t lane = 0; lane < lane_count; ++lane)
        lanes.push_back(std::make_unique<Shared>());
    std::atomic<bool> started{promoted};
    if (promoted) {
        const auto capacity = handoff_log_capacity(net.memory_bytes(), true, lane_count);
        for (NodeId client : clients) {
            try {
                for (size_t lane = 0; lane < lane_count; ++lane) {
                    const CompactLaneLayout layout(capacity, lane, lane_count);
                    auto ready = message(Kind::RecoveryReady, self);
                    ready.lane = static_cast<uint32_t>(lane);
                    ready.position = layout.global_slot(0) + recovered[lane];
                    net.send(client, ready);
                }
            } catch (const rdma::PeerUnavailable&) {
                // The barrier already resolved all leases of this client.
            }
        }
        std::cout << "HANDOFF_SERVICE_STARTED" << std::endl;
    }
    // Join workers before destroying their shared start flag.
    JoinWorkers join{lanes, workers};
    for (size_t lane = 0; lane < lane_count; ++lane) {
        Shared* shard = lanes[lane].get();
        workers.emplace_back([&, shard, lane] {
            replication_loop(*shard, net, replicas, lock_count, prepared_window,
                             inflight_window, profile, lane, lane_count, replication_batch, gc,
                             deadline, promoted, promoted ? recovered[lane] : 0, optimizations);
        });
    }
    for (size_t lane = 1; lane < lane_count; ++lane) {
        Shared* shard = lanes[lane].get();
        workers.emplace_back([&, shard, lane] {
            try {
                handoff_communication_loop(*shard, lanes, net, self,
                    clients, lock_count, profile, lane, lane_count, started, communication_batch, gc,
                    deadline.enabled(), optimizations.batch_release_acks);
            } catch (...) {
                shard->report_failure(std::current_exception());
            }
        });
    }
    // Lane zero's control loop owns the start/stop barrier.
    handoff_communication_loop(*lanes.front(), lanes, net, self, clients,
                    lock_count, profile, 0, lane_count, started, communication_batch, gc,
                    deadline.enabled(), optimizations.batch_release_acks);
}
} // namespace lock
