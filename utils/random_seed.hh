/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <random>

#include <seastar/core/sim.hh>

namespace utils {

// Seed for a random engine.
//
// Normally a fresh value from std::random_device.  When the seastar
// decision source is active (--sim-mode), the seed is drawn from its
// seeded "user" stream instead, so a run is reproducible from the
// decision-source seed.  Use this instead of std::random_device to seed
// every engine in non-test code.
inline uint64_t random_seed() {
    if (seastar::sim::active()) {
        return seastar::sim::next(seastar::sim::stream::user);
    }
    std::random_device rd;
    return (uint64_t(rd()) << 32) | rd();
}

}
