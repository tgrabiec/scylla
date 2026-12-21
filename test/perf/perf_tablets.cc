/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/assert.hh"
#include <fmt/ranges.h>
#include <limits>
#include <random>
#include <unordered_set>
#include <unistd.h>
#include <cstdio>
#include <iostream>

#include <seastar/core/sharded.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include "locator/tablets.hh"
#include "replica/tablet_mutation_builder.hh"
#include "replica/tablets.hh"
#include "locator/tablet_replication_strategy.hh"
#include "db/config.hh"
#include "schema/schema_builder.hh"
#include "service/storage_proxy.hh"
#include "service/raft/group0_state_machine.hh"
#include "service/raft/raft_group0_client.hh"
#include "raft/raft.hh"
#include "db/system_keyspace.hh"
#include "mutation/async_utils.hh"

#include "test/perf/perf.hh"
#include "test/lib/log.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/topology_builder.hh"
#include "service/storage_service.hh"

using namespace locator;
using namespace replica;

seastar::abort_source aborted;

static const size_t MiB = 1 << 20;

// Spins on the local shard until stopped, yielding at each preemption point.
// The reactor polls smp queues only between tasks, so a message to a busy
// shard waits for the end of the running task quota.
class shard_hog {
    bool _stop = false;
    future<> _done = make_ready_future<>();

    future<> run() {
        while (!_stop) {
            while (!need_preempt()) {
            }
            co_await coroutine::maybe_yield();
        }
    }
public:
    void start(scheduling_group sg) {
        _stop = false;
        _done = with_scheduling_group(sg, [this] { return run(); });
    }
    future<> stop() {
        _stop = true;
        return std::exchange(_done, make_ready_future<>());
    }
};

static
cql_test_config tablet_cql_test_config(unsigned schema_commitlog_segment_size_mb) {
    cql_test_config c;
    c.db_config->tablets_mode_for_new_keyspaces.set(db::tablets_mode_t::mode::enabled);
    // The tablet allocator scales a table's initial tablet count down when the
    // average number of tablet replicas per shard would exceed this goal (see
    // load_balancer::make_sizing_plan). The test pins each table to an exact
    // tablet count via tablet options, so raise the goal out of the way to keep
    // the count from being scaled down at creation time.
    c.db_config->tablets_per_shard_goal.set(std::numeric_limits<unsigned>::max());
    // The group0 raft command size limit is derived from the schema commitlog
    // segment size (roughly a quarter of it). Allow it to be raised so we can
    // apply tablet metadata commands several times larger than the ~32 MiB
    // default cap as a single command.
    if (schema_commitlog_segment_size_mb) {
        c.db_config->schema_commitlog_segment_size_in_mb.set(uint32_t(schema_commitlog_segment_size_mb));
    }
    return c;
}

static
future<table_id> add_table(cql_test_env& e, int tablet_count) {
    auto id = table_id(utils::UUID_gen::get_time_UUID());
    co_await e.create_table([id, tablet_count] (std::string_view ks_name) {
        return *schema_builder(this_smp_shard_count(), ks_name, id.to_sstring(), id)
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("r1", int32_type)
                // Create the table with exactly `tablet_count` tablets so that the
                // generated tablet metadata matches the table's tablet map and
                // applying it doesn't look like a tablet split/merge. pow2_count=false
                // lets us pin an arbitrary count without power-of-2 rounding.
                .set_tablet_options({
                    {"min_tablet_count", format("{}", tablet_count)},
                    {"max_tablet_count", format("{}", tablet_count)},
                    {"pow2_count", "false"},
                })
                .build();
    });
    co_return id;
}

static void report_times(std::string_view what, std::vector<double> times) {
    std::ranges::sort(times);
    testlog.info("{}: min {:.6f} [ms], median {:.6f} [ms], max {:.6f} [ms] ({} iterations)",
            what, times.front() * 1000, times[times.size() / 2] * 1000, times.back() * 1000, times.size());
}

static future<> test_basic_operations(app_template& app) {
    return do_with_cql_env_thread([&] (cql_test_env& e) {
        tablet_metadata tm;

        // Drive tablet metadata explicitly: the test pins each table's tablet
        // count via tablet options and spreads replicas across the fabricated
        // nodes built below. Disable the tablet load balancer so it doesn't
        // migrate or rebalance the tablets underneath the test once the metadata
        // is applied via group0.
        e.get_storage_service().local().set_tablet_balancing_enabled(false).get();

        int nr_tables = app.configuration()["tables"].as<int>();
        int tablets_per_table = app.configuration()["tablets-per-table"].as<int>();
        int rf = app.configuration()["rf"].as<int>();
        int nr_nodes = app.configuration()["nodes"].as<int>();
        if (nr_nodes == 0) {
            nr_nodes = rf;
        }
        if (nr_nodes < rf) {
            throw std::runtime_error(format("nodes ({}) must be >= rf ({})", nr_nodes, rf));
        }
        const auto tokens_per_node = app.configuration()["tokens-per-node"].as<int>();
        if (tokens_per_node < 1) {
            throw std::runtime_error("tokens-per-node must be positive");
        }
        const auto group0_iterations = app.configuration()["group0-iterations"].as<int>();
        if (group0_iterations < 1) {
            throw std::runtime_error("group0-iterations must be positive");
        }

        const auto shard_count = this_smp_shard_count();
        topology_builder topo(e);
        const auto initial_tokens = e.local_token_metadata_ptr()->sorted_tokens().size();
        std::vector<host_id> nodes;
        nodes.reserve(nr_nodes);
        for (int i = 0; i < nr_nodes; ++i) {
            nodes.push_back(topo.add_node(service::node_state::normal, shard_count));
        }
        // add_node() gives each node one token. Install the full ring in one
        // command so each simulated join only rebuilds a small ring.
        if (tokens_per_node > 1) {
            topo.modify_topology([&] (service::topology_mutation_builder& builder) {
                std::mt19937_64 rnd(0);
                for (auto id : nodes) {
                    std::unordered_set<dht::token> tokens;
                    while (std::cmp_less(tokens.size(), tokens_per_node)) {
                        tokens.insert(dht::token::from_int64(rnd()));
                    }
                    builder.with_node(raft::server_id(id.uuid()))
                            .set("num_tokens", static_cast<uint32_t>(tokens_per_node))
                            .set("tokens_string", sstring{})
                            .set("tokens", tokens);
                }
            });
        }
        const auto ring_size = e.local_token_metadata_ptr()->sorted_tokens().size();
        SCYLLA_ASSERT(ring_size == initial_tokens + nodes.size() * tokens_per_node);
        testlog.info("Added {} nodes with {} tokens each, {} tokens in the ring", nodes.size(), tokens_per_node, ring_size);

        // With --busy-shards, hogs run during the cross-shard steps: the tablet_metadata
        // copies, the token_metadata clones and the group0 commands. The hog's group has
        // 1 share, so it takes CPU from the test only while the shard would otherwise be idle.
        sharded<shard_hog> hogs;
        hogs.start().get();
        auto stop_hogs = defer([&] () noexcept { hogs.stop().get(); });
        const bool busy_shards = app.configuration().contains("busy-shards");
        std::optional<scheduling_group> hog_sg;
        auto start_hogs = [&] {
            if (!busy_shards) {
                return;
            }
            if (!hog_sg) {
                hog_sg = create_scheduling_group("perf_hog", 1).get();
            }
            hogs.invoke_on_all([sg = *hog_sg] (shard_hog& h) { h.start(sg); }).get();
            testlog.info("Started a CPU hog on every shard");
        };
        auto pause_hogs = [&] {
            hogs.invoke_on_all(&shard_hog::stop).get();
        };

        size_t total_tablets = 0;

        std::vector<table_id> ids;
        ids.resize(nr_tables);
        for (int i = 0; i < nr_tables; ++i) {
            ids[i] = add_table(e, tablets_per_table).get();
        }

        testlog.info("Generating tablet metadata");

        for (int i = 0; i < nr_tables; ++i) {
            tablet_map tmap(tablets_per_table);

            for (tablet_id j : tmap.tablet_ids()) {
                aborted.check();
                thread::maybe_yield();
                tablet_replica_set replicas;
                for (int k = 0; k < rf; ++k) {
                    const auto host = nodes[(total_tablets + k) % nodes.size()];
                    replicas.push_back({host, 0});
                }
                SCYLLA_ASSERT(std::cmp_equal(replicas.size(), rf));
                tmap.set_tablet(j, tablet_info{std::move(replicas)});
                ++total_tablets;
            }

            tm.set_tablet_map(ids[i], std::move(tmap));
        }

        testlog.info("Total tablet count: {}", total_tablets);

        testlog.info("Size of tablet_metadata in memory: {} KiB",
                     (tm.external_memory_usage() + sizeof(tablet_metadata)) / 1024);

        tablet_metadata tm2;
        auto time_to_copy = duration_in_seconds([&] {
            tm2 = tm.copy().get();
        });

        testlog.info("Copied in {:.6f} [ms]", time_to_copy.count() * 1000);

        auto time_to_clear = duration_in_seconds([&] {
            tm2.clear_gently().get();
        });

        testlog.info("Cleared in {:.6f} [ms]", time_to_clear.count() * 1000);

        const auto update_iterations = app.configuration()["update-iterations"].as<int>();
        if (update_iterations < 2 || update_iterations % 2) {
            throw std::runtime_error("update-iterations must be positive and even");
        }
        start_hogs();
        {
            std::vector<double> copy_times;
            std::vector<double> clear_times;
            for (int i = 0; i < update_iterations; ++i) {
                tablet_metadata c;
                copy_times.push_back(duration_in_seconds([&] { c = tm.copy().get(); }).count());
                clear_times.push_back(duration_in_seconds([&] { c.clear_gently().get(); }).count());
            }
            report_times("Repeated tablet_metadata copy", std::move(copy_times));
            report_times("Repeated tablet_metadata clear", std::move(clear_times));
        }
        pause_hogs();

        auto time_to_save = duration_in_seconds([&] {
            save_tablet_metadata(e.local_db(), tm, api::new_timestamp()).get();
        });

        testlog.info("Saved in {:.6f} [ms]", time_to_save.count() * 1000);

        auto time_to_read = duration_in_seconds([&] {
            tm2 = read_tablet_metadata(e.local_qp()).get();
        });
        SCYLLA_ASSERT(tm == tm2);

        testlog.info("Read in {:.6f} [ms]", time_to_read.count() * 1000);

        utils::chunked_vector<canonical_mutation> muts;
        auto time_to_read_muts = duration_in_seconds([&] {
            replica::read_tablet_mutations(e.db(), [&] (canonical_mutation m) {
                muts.emplace_back(m);
            }).get();
        });

        testlog.info("Read mutations in {:.6f} [ms] {} mutations", time_to_read_muts.count() * 1000, muts.size());

        auto time_to_read_hosts = duration_in_seconds([&] {
            replica::read_required_hosts(e.local_qp()).get();
        });

        testlog.info("Read required hosts in {:.6f} [ms]", time_to_read_hosts.count() * 1000);

        auto cm_size = 0;
        for (auto&& cm : muts) {
            cm_size += cm.representation().size();
        }

        testlog.info("Size of canonical mutations: {:.6f} [MiB]", double(cm_size) / MiB);

        // Measure the group0 command size and the time to apply it when tablet
        // mutations are routed through group0_update_collector, the way the write
        // path builds and commits the command.
        {
            const size_t max_mutation_size = app.configuration()["command-max-mutation-size-mb"].as<size_t>() * MiB;
            const auto tablets_schema = db::system_keyspace::tablets();

            utils::chunked_vector<mutation> unfrozen_muts;
            unfrozen_muts.reserve(muts.size());
            for (const auto& cm : muts) {
                unfrozen_muts.push_back(to_mutation_gently(cm, tablets_schema).get());
            }

            service::group0_update_collector collector(max_mutation_size);
            utils::chunked_vector<canonical_mutation> collected;
            auto time_to_collect = duration_in_seconds([&] {
                for (auto& m : unfrozen_muts) {
                    collector.add(std::move(m)).get();
                }
                collected = collector.collect().get();
            });

            size_t collected_size = 0;
            size_t max_piece_size = 0;
            for (const auto& cm : collected) {
                collected_size += cm.representation().size();
                max_piece_size = std::max<size_t>(max_piece_size, cm.representation().size());
            }

            testlog.info("Size of group0 command via group0_update_collector (max_mutation_size={} MiB): "
                         "{:.6f} [MiB] ({} serialized mutations, max {:.6f} MiB), collected in {:.6f} [ms]",
                         max_mutation_size / MiB, double(collected_size) / MiB, collected.size(),
                         double(max_piece_size) / MiB, time_to_collect.count() * 1000);

            auto& group0_client = e.get_raft_group0_client();
            seastar::abort_source as;
            start_hogs();
            try {
                for (int i = 0; i < group0_iterations; ++i) {
                    // Copy the payload outside the timer only if we need it again.
                    auto payload = i + 1 == group0_iterations ? std::move(collected) : collected;
                    const auto reloads = e.get_topology_state_machine().local().reload_count;
                    auto time_to_apply = duration_in_seconds([&] {
                        auto guard = group0_client.start_operation(as).get();
                        auto cmd = group0_client.prepare_command(
                                service::topology_change{.mutations{std::move(payload)}}, guard, "Apply whole tablet metadata");
                        group0_client.add_entry(std::move(cmd), std::move(guard), as).get();
                    });
                    SCYLLA_ASSERT(e.get_topology_state_machine().local().reload_count > reloads);
                    testlog.info("Applied whole tablet metadata to group0 in {:.6f} [ms]", time_to_apply.count() * 1000);
                }
            } catch (const raft::command_is_too_big_error& ex) {
                testlog.error("Could not apply tablet metadata to group0 as a single command: {}", ex);
            }

            // Clone token_metadata on every other shard, as a topology change does before
            // installing it. Times until all shards have their clone.
            {
                if (auto settle = app.configuration()["settle-ms"].as<int>(); settle > 0) {
                    testlog.info("Settling for {} ms", settle);
                    seastar::sleep(std::chrono::milliseconds(settle)).get();
                }
                std::vector<double> clone_times;
                std::vector<double> clear_times;
                std::vector<std::unique_ptr<token_metadata>> clones(smp::count);
                const auto tm_ptr = e.local_token_metadata_ptr();
                const token_metadata& tm0 = *tm_ptr;
                // Generic, so that the branch which the build lacks isn't checked.
                auto clone_on_others = [&] (const auto& tm) {
                    if constexpr (requires { tm.share_for_other_shards(); }) {
                        // Clone the way a topology change does, from members shared on this shard.
                        auto shared = tm.share_for_other_shards().get();
                        smp::invoke_on_others([&] () -> future<> {
                            clones[this_shard_id()] = std::make_unique<token_metadata>(co_await tm.clone_async(shared[this_shard_id()]));
                        }).get();
                    } else {
                        smp::invoke_on_others([&] () -> future<> {
                            clones[this_shard_id()] = std::make_unique<token_metadata>(co_await tm.clone_async());
                        }).get();
                    }
                };
                for (int i = 0; i < update_iterations; ++i) {
                    clone_times.push_back(duration_in_seconds([&] {
                        clone_on_others(tm0);
                    }).count());
                    clear_times.push_back(duration_in_seconds([&] {
                        smp::invoke_on_others([&] () -> future<> {
                            co_await clones[this_shard_id()]->clear_gently();
                            clones[this_shard_id()].reset();
                        }).get();
                    }).count());
                }
                report_times("Cloned token_metadata on all shards", std::move(clone_times));
                report_times("Cleared token_metadata clones on all shards", std::move(clear_times));
            }

            // Change one tablet per command. The even iteration count restores the original replicas.
            std::vector<double> update_times;
            const auto& tmap = tm.get_tablet_map(ids.front());
            const auto token = tmap.get_last_token(tmap.first_tablet());
            const auto original = tmap.get_tablet_info(tmap.first_tablet()).replicas;
            for (int i = 0; i < update_iterations; ++i) {
                auto replicas = original;
                if (i % 2 == 0 && shard_count > 1) {
                    replicas.front().shard ^= 1;
                }
                const auto reloads = e.get_topology_state_machine().local().reload_count;
                update_times.push_back(duration_in_seconds([&] {
                    auto guard = group0_client.start_operation(as).get();
                    replica::tablet_mutation_builder builder(guard.write_timestamp(), ids.front());
                    builder.set_replicas(token, std::move(replicas));
                    utils::chunked_vector<canonical_mutation> updates;
                    updates.emplace_back(builder.build());
                    auto cmd = group0_client.prepare_command(
                            service::topology_change{.mutations{std::move(updates)}}, guard, "Change one tablet");
                    group0_client.add_entry(std::move(cmd), std::move(guard), as).get();
                }).count());
                SCYLLA_ASSERT(e.get_topology_state_machine().local().reload_count > reloads);
            }
            report_times("Changed one tablet through group0", std::move(update_times));
            pause_hogs();
        }

        auto&& tablets_table = e.local_db().find_column_family(db::system_keyspace::tablets());
        testlog.info("Disk space used by system.tablets: {:.6f} [MiB]", double(tablets_table.get_stats().sstables_live_disk_space_used.on_disk) / MiB);

        locator::tablet_metadata_change_hint hint;

        // Migrate one tablet to a different shard on its first replica's node.
        // This is a valid intra-node migration (the destination host still
        // exists in the topology) and exercises the tablet_metadata_change_hint
        // / partial reload path below.
        {
            const auto last_table_id = ids.back();
            const auto& tmap = tm.get_tablet_map(last_table_id);

            auto ts = utils::UUID_gen::micros_timestamp(e.get_system_keyspace().local().get_last_group0_state_id().get()) + 1;

            const auto tb = tmap.first_tablet();
            replica::tablet_mutation_builder builder(ts++, last_table_id);
            const auto token = tmap.get_last_token(tb);

            // Move the first replica to a different shard on the same node,
            // leaving the other replicas in place.
            auto new_replicas = tmap.get_tablet_info(tb).replicas;
            const auto dst_shard = shard_id(shard_count > 1 ? (new_replicas.front().shard ^ 1) : new_replicas.front().shard);
            new_replicas.front() = tablet_replica {new_replicas.front().host, dst_shard};
            builder.set_new_replicas(token, std::move(new_replicas));
            builder.set_stage(token, tablet_transition_stage::streaming);
            builder.set_transition(token, tablet_transition_kind::migration);

            utils::chunked_vector<mutation> muts;
            muts.push_back(builder.build());
            e.local_db().apply(freeze(muts), db::no_timeout).get();
            replica::update_tablet_metadata_change_hint(hint, muts.front());
        }

        using clk = std::chrono::high_resolution_clock;

        const auto start_full_reload = clk::now();
        const auto tm_full_reload = read_tablet_metadata(e.local_qp()).get();
        const auto end_full_reload = clk::now();
        const auto full_reload_duration = std::chrono::duration<double, std::milli>(end_full_reload - start_full_reload);

        const auto start_partial_reload = clk::now();
        update_tablet_metadata(e.local_db(), e.local_qp(), tm, hint).get();
        const auto end_partial_reload = clk::now();
        const auto partial_reload_duration = std::chrono::duration<double, std::milli>(end_partial_reload - start_partial_reload);

        SCYLLA_ASSERT(tm == tm_full_reload);

        testlog.info("Tablet metadata reload:\nfull    {:>8.2f}ms\npartial {:>8.2f}ms", full_reload_duration.count(), partial_reload_duration.count());

        // HACK: skip shutdown. Stopping the database is quadratic in the shard's compaction
        // groups (SCYLLADB-7631) and takes ~35 min with 32k groups per shard.
        std::cout.flush();
        std::fflush(stdout);
        std::fflush(stderr);
        ::_exit(0);
    }, tablet_cql_test_config(app.configuration()["schema-commitlog-segment-size-mb"].as<unsigned>()));
}

namespace perf {

int scylla_tablets_main(int argc, char** argv) {
    namespace bpo = boost::program_options;
    app_template app;
    app.add_options()
            ("tables", bpo::value<int>()->default_value(8), "Number of tables to create.")
            ("tablets-per-table", bpo::value<int>()->default_value(16384), "Number of tablets per table.")
            ("rf", bpo::value<int>()->default_value(3), "Number of replicas per tablet.")
            ("tokens-per-node", bpo::value<int>()->default_value(256),
                    "Number of vnode tokens per added node in the topology used by group0.")
            ("group0-iterations", bpo::value<int>()->default_value(1),
                    "Number of times to apply the same tablet metadata through group0.")
            ("update-iterations", bpo::value<int>()->default_value(200),
                    "Number of tablet_metadata copies, and of single-tablet changes through group0, to time. Must be even.")
            ("nodes", bpo::value<int>()->default_value(0),
                    "Number of nodes to add to the topology and spread tablet replicas over "
                    "(0 = use rf). Must be >= rf.")
            ("command-max-mutation-size-mb", bpo::value<size_t>()->default_value(service::group0_update_collector::default_max_mutation_size / MiB),
                    "Max in-memory size of a single mutation in the group0 command built via group0_update_collector (controls splitting).")
            ("schema-commitlog-segment-size-mb", bpo::value<unsigned>()->default_value(256),
                    "Override schema_commitlog_segment_size_in_mb (0 = use the server default). The group0 raft "
                    "command size limit is roughly a quarter of this, so raising it allows applying larger "
                    "tablet metadata commands as a single command (see SCYLLADB-2856).")
            ("settle-ms", bpo::value<int>()->default_value(0),
                    "Sleep this long before cloning token_metadata on all shards, so background work "
                    "left by the group0 writes (memtable flushes, compaction) finishes first.")
            ("busy-shards", "Keep every shard busy with a low-priority CPU hog, so cross-shard calls wait for the target's task quota to end.")
            ("verbose", "Enables standard logging")
            ;
    return app.run(argc, argv, [&] {
        return seastar::async([&] {
            if (!app.configuration().contains("verbose")) {
                auto testlog_level = logging::logger_registry().get_logger_level("testlog");
                logging::logger_registry().set_all_loggers_level(seastar::log_level::warn);
                logging::logger_registry().set_logger_level("testlog", testlog_level);
            }
            auto stop_test = defer([] noexcept {
                aborted.request_abort();
            });
            logalloc::prime_segment_pool(memory::stats().total_memory(), memory::min_free_memory()).get();
            try {
                test_basic_operations(app).get();
            } catch (seastar::abort_requested_exception&) {
                // Ignore
            } catch (...) {
                on_fatal_internal_error(testlog, format("Aborting on unhandled exception: {}", std::current_exception()));
            }
        });
    });
}

} // namespace perf
