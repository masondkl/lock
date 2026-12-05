#pragma once
#include "lock/config.h"
#include <chrono>
#include <cstdint>
#include <limits>
#include <stdexcept>

namespace lock {
struct HandoffDeadline {
    static constexpr uint64_t tick_ns = 1'000;
    static constexpr uint64_t max_offset_ns = uint64_t{std::numeric_limits<uint32_t>::max()} * tick_ns;
    uint64_t lease_ns = 0;
    uint64_t error_ns = 0;
    uint64_t work_ns = 0;
    uint64_t fallback_ns = 100'000;
    bool leader_mediated = false;
    uint64_t epoch_ns = 0;

    bool enabled() const { return lease_ns != 0; }
    void validate() const {
        if (enabled() && (!work_ns || error_ns > lease_ns / 2 ||
                          work_ns >= lease_ns - 2 * error_ns))
            throw std::invalid_argument("Handoff lease must exceed twice the clock error plus the work bound");
        if (epoch_ns && (epoch_ns % tick_ns || epoch_ns > std::numeric_limits<uint64_t>::max() - max_offset_ns ||
                         lease_ns > max_offset_ns))
            throw std::invalid_argument("invalid compact Handoff deadline epoch or lease");
    }
    static uint64_t now() {
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        if (ns <= 0) throw std::runtime_error("authority clock must use a shared positive epoch");
        return static_cast<uint64_t>(ns);
    }
    uint64_t expires_at(uint64_t sample) const {
        if (sample > std::numeric_limits<uint64_t>::max() - lease_ns)
            throw std::overflow_error("authority deadline overflow");
        const auto end = sample + lease_ns;
        if (!epoch_ns) return end;
        // The client and recovery use the same rounded deadline. Never
        // round an authorization later or truncate an overflowing tick count.
        const auto rounded = end / tick_ns * tick_ns;
        (void)encode(rounded);
        return rounded;
    }
    uint32_t encode(uint64_t deadline) const {
        if (!epoch_ns || deadline <= epoch_ns || deadline % tick_ns || deadline - epoch_ns > max_offset_ns)
            throw std::out_of_range("deadline outside compact Handoff epoch");
        return static_cast<uint32_t>((deadline - epoch_ns) / tick_ns);
    }
    uint64_t decode(uint32_t ticks) const {
        if (!epoch_ns || !ticks)
            throw std::invalid_argument("invalid compact Handoff deadline");
        return epoch_ns + uint64_t{ticks} * tick_ns;
    }
    bool can_start(uint64_t sample, uint64_t deadline) const {
        return sample < deadline && error_ns < deadline - sample &&
               work_ns < deadline - sample - error_ns;
    }
    bool expired(uint64_t sample, uint64_t deadline) const {
        return sample >= deadline && error_ns <= sample - deadline;
    }
};
inline HandoffDeadline handoff_deadline_options(const Options& options) {
    auto ns = [&](const char* option, uint64_t default_us = 0) {
        const auto us = options.number(option, default_us);
        if (us > std::numeric_limits<uint64_t>::max() / 1000)
            throw std::invalid_argument("Handoff timing parameter overflows nanoseconds");
        return us * 1000;
    };
    const auto leader_mediated = options.number("handoff-leader-mediated", 0);
    if (leader_mediated > 1)
        throw std::invalid_argument("handoff-leader-mediated must be 0 or 1");
    HandoffDeadline deadline{ns("handoff-lease-us"), ns("handoff-clock-error-us"),
                             ns("handoff-work-bound-us"), ns("handoff-fallback-us", 100),
                             leader_mediated != 0, ns("handoff-epoch-us")};
    if (deadline.enabled() && !options.has("handoff-clock-error-us"))
        throw std::invalid_argument("fixed deadlines require an explicit clock error bound");
    if (deadline.enabled() && !deadline.epoch_ns)
        throw std::invalid_argument("fixed deadlines require a shared --handoff-epoch-us");
    if (!deadline.enabled() && (deadline.error_ns || deadline.work_ns || deadline.leader_mediated || deadline.epoch_ns))
        throw std::invalid_argument("Handoff timing options require handoff-lease-us");
    deadline.validate();
    return deadline;
}
} // namespace lock
