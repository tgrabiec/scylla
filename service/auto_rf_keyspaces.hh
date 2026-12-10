/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <span>
#include <string_view>

namespace service {

// The system keyspaces with an automatic replication factor (auto-RF). Where one uses
// tablets with rack lists, it replicates to every rack of the DCs it replicates to: the
// first node of a new rack in such a DC adds the rack. Adding a DC and removing racks are
// done by hand, with ALTER KEYSPACE.
inline std::span<const std::string_view> auto_rf_keyspaces() {
    static constexpr std::array<std::string_view, 0> keyspaces{};
    return keyspaces;
}

}
