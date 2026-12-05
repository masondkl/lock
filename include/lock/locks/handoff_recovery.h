#pragma once
#include "lock/locks/handoff_deadline.h"
#include "lock/rdma/transport.h"

namespace lock {
void install_handoff_promotion_trigger();
// The controller stops the original leader before signaling both survivors.
// Only the designated replacement returns to enter normal service.
std::vector<uint64_t> recover_handoff(rdma::Transport& net, const std::vector<NodeId>& replicas,
                         const HandoffDeadline& deadline, size_t locks,
                         uint64_t watchdog_seconds, size_t lanes = 1);
} // namespace lock
