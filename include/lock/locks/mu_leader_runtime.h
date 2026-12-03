#pragma once
#include "lock/rdma/transport.h"
#include <cstddef>
#include <vector>

namespace lock {
void run_mu_leader(rdma::Transport& net, NodeId self,
                   const std::vector<NodeId>& replicas,
                   const std::vector<NodeId>& clients, size_t lock_count,
                   size_t inflight_window, bool profile,
                   size_t lane_count = 1, size_t replication_batch = 8,
                        size_t communication_batch = 64, size_t first_lane = 0, size_t owners = 1);
} // namespace lock
