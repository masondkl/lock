#pragma once
#include "lock/rdma/transport.h"
#include "lock/locks/handoff_deadline.h"
#include <cstddef>
#include <vector>
namespace lock {
struct HandoffOptimizations {
    bool coalesce_frontiers = true;
    bool retirement_helper = false;
    bool batch_release_acks = false;
};
void run_handoff_leader(rdma::Transport& net, NodeId self,
                        const std::vector<NodeId>& replicas,
                        const std::vector<NodeId>& clients,
                        size_t lock_count, size_t prepared_window,
                        size_t inflight_window, bool profile,
                        size_t lane_count = 1, size_t replication_batch = 8,
                        size_t communication_batch = 64, bool gc = false,
                        HandoffDeadline deadline = {}, bool promoted = false,
                        const std::vector<uint64_t>& recovered = {},
                        HandoffOptimizations optimizations = {});
} // namespace lock
