#include "lock/bench/client.h"
#include "lock/config.h"
#include "lock/locks/backend.h"
#include "lock/rdma/transport.h"
#include <iostream>
#include <limits>
#include <stdexcept>
namespace {
std::vector<lock::NodeId> ids(const std::vector<std::string>& list) {
    std::vector<lock::NodeId> result;
    for (const auto& v : list) {
        auto id = std::stoul(v);
        if (id == 0 || id > 255) throw std::invalid_argument("invalid node ID");
        result.push_back(id);
    }
    return result;
}
}
int main(int argc, char** argv) {
    try {
        lock::Options opt(argc, argv);
        lock::rdma::Config net_cfg;
        net_cfg.self = opt.number("node-id", 0);
        net_cfg.peers = lock::rdma::parse_peers(opt.require("peers"));
        net_cfg.tcp_port = opt.number("tcp-port", 18515);
        net_cfg.ib_port = opt.number("ib-port", 1);
        net_cfg.device = opt.get("device");
        net_cfg.memory_bytes = opt.number("memory-mib", 128) * 1024ULL * 1024;
        lock::ClientConfig cfg;
        cfg.self = net_cfg.self;
        cfg.replicas = ids(opt.list("replicas"));
        cfg.backend = lock::parse_backend(opt.require("backend"));
        cfg.client_count = opt.list("clients").size();
        cfg.mu_lanes = opt.number("mu-lanes", 1);
        if (cfg.mu_lanes < 1 || cfg.mu_lanes > 8)
            throw std::invalid_argument("mu-lanes must be 1..8");
        if (!lock::uses_replicated_log(cfg.backend) && cfg.mu_lanes != 1)
            throw std::invalid_argument("only Mu and Handoff use Mu lanes");
        cfg.ordering_shards = opt.number("ordering-shards", 1);
        if (!cfg.ordering_shards || cfg.ordering_shards > cfg.replicas.size() ||
            cfg.ordering_shards > cfg.mu_lanes || (cfg.ordering_shards > 1 && !lock::uses_replicated_log(cfg.backend)))
            throw std::invalid_argument("invalid ordering shard count");
        if (lock::uses_replicated_log(cfg.backend)) {
            net_cfg.replication_lanes = cfg.mu_lanes;
            net_cfg.client_lane_peers.assign(cfg.replicas.begin(), cfg.replicas.begin() + cfg.ordering_shards);
        }
        cfg.lock_count = opt.number("locks", 1000);
        if (opt.has("kv-get-percent")) cfg.kv_get_percent = opt.number("kv-get-percent", 0);
        cfg.kv_shards = opt.number("kv-shards", 1);
        cfg.local_lock = opt.number("local-lock", 0) != 0;
        cfg.key_bytes = opt.number("key-bytes", cfg.key_bytes);
        cfg.value_bytes = opt.number("value-bytes", cfg.value_bytes);
        cfg.critical_section_ops = opt.number("critical-section-ops", 1);
        if (cfg.critical_section_ops > 1)
            throw std::invalid_argument("critical-section-ops must be 0 or 1");
        cfg.outstanding = opt.number("outstanding", 1);
        cfg.workers = opt.number("workers", 1);
        cfg.distribution = opt.get("distribution", "uniform");
        cfg.seed = opt.number("seed", 2026);
        cfg.warmup_seconds = opt.number("warmup-seconds", 5);
        cfg.duration_seconds = opt.number("duration-seconds", 15);
        cfg.latency_sample_capacity = lock::LatencySamples::capacity_for(
            cfg.duration_seconds, opt.number("latency-sample-capacity", 0));
        cfg.watchdog_seconds = opt.number("watchdog-seconds", 90);
        cfg.cas_release_guarded = opt.number("cas-release-guarded", 0) != 0;
        cfg.handoff_peer_read = opt.number("handoff-peer-read", 0) != 0;
        const auto gc = opt.number("handoff-gc", 0);
        if (gc > 1 || (gc && cfg.backend != lock::Backend::Handoff))
            throw std::invalid_argument("handoff-gc requires handoff and 0 or 1");
        cfg.handoff_gc = gc != 0;
        if (cfg.handoff_peer_read && cfg.backend != lock::Backend::Handoff)
            throw std::invalid_argument("peer READ is only supported by handoff");
        lock::rdma::Transport net(net_cfg);
        net.connect();
        std::cout << "READY node=" << cfg.self << std::endl;
        lock::ClientEngine engine(net, cfg);
        engine.run();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "ERROR " << e.what() << std::endl;
        return 1;
    }
}
