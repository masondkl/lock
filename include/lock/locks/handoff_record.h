#pragma once
#include "lock/locks/handoff_deadline.h"
#include "lock/locks/mu_encoding.h"
#include <cstddef>
#include <cstring>

namespace lock {
inline constexpr size_t kHandoffDeadlineRecordBytes = sizeof(uint64_t) + sizeof(uint32_t);

// Packed byte layout keeps a 12-byte stride without unaligned typed accesses:
// command at byte 0, microsecond offset from the trial epoch at byte 8.
inline void pack_handoff_record(std::byte* dest, const Message& command, const HandoffDeadline& deadline) {
    if (message_kind(command) != Kind::Acquire)
        throw std::invalid_argument("fixed Handoff records require an acquisition");
    const auto header = pack_mu_command(command);
    const auto ticks = deadline.encode(command.deadline_ns);
    std::memcpy(dest, &header, sizeof(header));
    std::memcpy(dest + sizeof(header), &ticks, sizeof(ticks));
}

inline Message unpack_handoff_record(const std::byte* source, const HandoffDeadline& deadline) {
    uint64_t header;
    uint32_t ticks;
    std::memcpy(&header, source, sizeof(header));
    std::memcpy(&ticks, source + sizeof(header), sizeof(ticks));
    auto command = unpack_mu_command(header);
    command.deadline_ns = deadline.decode(ticks);
    return command;
}
} // namespace lock
