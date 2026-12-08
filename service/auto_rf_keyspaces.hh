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

inline constexpr std::string_view audit_keyspace_name = "audit";
// The replication factor per DC where the keyspace is created on vnodes.
inline constexpr unsigned audit_vnode_rf = 3;

inline constexpr std::string_view system_traces_keyspace_name = "system_traces";
// The replication factor where the keyspace is created on vnodes.
inline constexpr unsigned system_traces_vnode_rf = 2;

// The system keyspaces with an automatic replication factor (auto-RF). Where one uses
// tablets with rack lists, it replicates to every rack of the DCs it replicates to: the
// first node of a new rack in such a DC adds the rack. Adding a DC and removing racks are
// done by hand, with ALTER KEYSPACE.
inline std::span<const std::string_view> auto_rf_keyspaces() {
    static constexpr auto keyspaces = std::to_array<std::string_view>({
        audit_keyspace_name,
        system_traces_keyspace_name,
    });
    return keyspaces;
}

}
