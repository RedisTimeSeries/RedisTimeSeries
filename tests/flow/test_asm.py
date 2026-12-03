import time
import random
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import redis

from includes import Env, VALGRIND, SANITIZER, RUNNER_LABEL
from utils import migrate_slots_back_and_forth, fill_ts_data, wait_for_valid_cluster, get_timeout


MIGRATION_CYCLES = 10


def test_asm_without_data():
    env = Env(shardsCount=2, decodeResponses=True)
    if env.env != "oss-cluster":  # TODO: convert to a proper fixture (here and below)
        env.skip()

    for _ in range(MIGRATION_CYCLES):
        migrate_slots_back_and_forth(env, wait_for_valid_cluster)


def test_asm_with_data():
    env = Env(shardsCount=2, decodeResponses=True)
    if env.env != "oss-cluster":
        env.skip()

    fill_ts_data(env, number_of_keys=100, samples_per_key=10, label="test")
    for _ in range(MIGRATION_CYCLES):
        migrate_slots_back_and_forth(env, wait_for_valid_cluster)


def test_asm_keeps_no_evict():
    """
    RED-213286: BLESS (Redis 8.12) marks a key NO-EVICT. ASM sends a series as RESTORE (which doesn't carry the flag)
    followed by BLESS SET, so a blessed series must stay blessed on its new owner and leave the old owner's index.
    """
    env = Env(shardsCount=2, decodeResponses=True)
    if env.env != "oss-cluster":
        env.skip()
    conns = [env.getConnection(i) for i in range(env.shardsCount)]
    try:
        conns[0].execute_command("BLESS", "GET", "missing")
    except redis.exceptions.ResponseError as e:
        if "unknown command" in str(e):
            env.skip()

    number_of_keys = 100
    fill_ts_data(env, number_of_keys=number_of_keys, samples_per_key=10, label="test")
    # Bless every other series, on the shard that holds it.
    blessed = set()
    for conn in conns:
        for key in sorted(conn.execute_command("KEYS", "*"))[::2]:
            conn.execute_command("BLESS", "SET", key, "NO-EVICT")
            blessed.add(key)

    def bless_scan(conn):
        cursor, keys = "0", []
        while True:
            cursor, batch = conn.execute_command("BLESS", "SCAN", cursor, "NO-EVICT")
            keys += batch
            if cursor == "0":
                return sorted(keys)

    def views():
        return [(set(conn.execute_command("KEYS", "*")), conn.execute_command("INFO", "stats")["blessed_keys"])
                for conn in conns]

    def assert_flags_follow_series(env):
        wait_for_valid_cluster(env)
        # KEYS lists only the slots a node owns, but INFO blessed_keys still counts the blessed series the old owner
        # hasn't trimmed yet, so wait for its index to shrink.
        deadline = time.time() + get_timeout()
        while not all(count == len(keys & blessed) for keys, count in views()) and time.time() < deadline:
            time.sleep(0.1)
        current = views()
        assert sum(len(keys) for keys, _ in current) == number_of_keys, [len(keys) for keys, _ in current]
        for conn, (keys, count) in zip(conns, current):
            assert count == len(keys & blessed), (count, len(keys & blessed))
            assert bless_scan(conn) == sorted(keys & blessed)
            for key in keys:
                assert conn.execute_command("BLESS", "GET", key) == (["NO-EVICT"] if key in blessed else []), key

    assert_flags_follow_series(env)
    migrate_slots_back_and_forth(env, assert_flags_follow_series)


def test_asm_with_data_and_queries_during_migrations():
    env = Env(shardsCount=2, decodeResponses=True, noLog=False, moduleArgs="ts-topology-events no")
    if env.env != "oss-cluster":
        env.skip()

    # The Intel macOS runners (macos-15-intel, macos-26-intel) are the slowest hosted
    # runners and can't reliably serve the multi-shard query within LibMR's 5s max-idle
    # during migration churn, so they occasionally trip the max-idle timeout instead of
    # the expected slot-ranges error. On macos-26-intel the same query took 1-5.5s even
    # right after a timeout (MOD-19468). Not a product bug -- ARM macOS and Linux pass.
    if RUNNER_LABEL.startswith("macos") and RUNNER_LABEL.endswith("-intel"):
        env.skip()

    number_of_keys = 1000 if not (VALGRIND or SANITIZER or env.useTLS) else 100
    samples_per_key = 150
    fill_ts_data(env, number_of_keys, samples_per_key, label1=17, label2=19)

    command = "TS.MRANGE - + FILTER label1=17 GROUPBY label1 REDUCE count"

    def validate_result(result):
        ((filtered_by, withlabels, samples),) = result
        assert filtered_by == "label1=17"
        assert withlabels == []  # No WITHLABLES
        assert len(samples) == samples_per_key
        assert all(int(sample[1]) == number_of_keys for sample in samples)

    validate_queries_during_migrations(
        env, post_migration=wait_for_valid_cluster, command=command, validate_result=validate_result
    )


def validate_queries_during_migrations(env, post_migration, command, validate_result):
    """
    Runs command from random shards in a loop while slots migrate back and forth, validating every result.

    env: the cluster test environment.
    post_migration: callback invoked with env after each migration completes (e.g. wait_for_valid_cluster
    to wait for a consistent view of the cluster amongst all nodes, before continuing to other migrations)
    command: the query to run repeatedly (as a single string).
    validate_result: callback invoked with the command's reply to assert it is correct.
    """
    # Two transient errors can surface while slots migrate; both are expected and tolerated (strings
    # must match libmr_commands.c):
    # - SLOT_RANGES_ERROR: a race between nodes propagating ownership of slots and a parallel multi-node
    #   command might lead to response on same slots from multiple nodes (or the opposite: missed slots).
    # - TOPOLOGY_CHANGED_ERROR: a topology change is seen mid-command (across the fan-out to all nodes)
    #   so in-flight executions are killed early and this is returned.
    SLOT_RANGES_ERROR = "Query requires unavailable slots"
    TOPOLOGY_CHANGED_ERROR = "A multi-shard command failed because the cluster topology has changed"

    # Two flavors of the same query check, both hitting a random shard:
    # - strict: used when the topology is settled (baseline + right after each migration
    #   completes) -> the query must succeed and be correct; no transient error tolerated.
    # - tolerable: used in the background loop while slots may be mid-migration -> an occasional
    #   SLOT_RANGES_ERROR is expected and skipped, otherwise the result is validated.
    def strict_validation(env):
        conn = env.getConnection(random.randrange(env.shardsCount))
        validate_result(conn.execute_command(command))

    def tolerable_validation(env):
        conn = env.getConnection(random.randrange(env.shardsCount))
        try:
            result = conn.execute_command(command)
        except redis.exceptions.ResponseError as x:
            assert str(x) in (SLOT_RANGES_ERROR, TOPOLOGY_CHANGED_ERROR), str(x)
            return
        validate_result(result)

    def validate_after_migration(env):
        post_migration(env)
        strict_validation(env)

    # First validate the result on the "static" cluster
    strict_validation(env)

    # Now validate the command's result in a loop during the back and forth migrations
    done = threading.Event()

    def validate_command_in_a_loop():
        while not done.is_set():
            tolerable_validation(env)

    def migrate_slots():
        for _ in range(MIGRATION_CYCLES):
            if done.is_set():
                break
            migrate_slots_back_and_forth(env, validate_after_migration)

    with ThreadPoolExecutor() as executor:
        futures = map(executor.submit, [validate_command_in_a_loop, migrate_slots])
        try:
            for future in as_completed(futures):
                # On a healthy run slot migrations should complete cleanly and we then signal the validator loop to exit
                done.set()
                # This will raise an exception in case the validation function failed
                future.result()
        except TimeoutError as e:
            # Under sanitizer, the migration may occasionally get stuck in 'init-rdbchannel' state.
            # This is a known issue and will be fixed by MOD-15307; for now treat it as a pass and bail out.
            if SANITIZER and "state is init-rdbchannel" in str(e):
                print(f"Ignoring known sanitizer migration timeout: {e}")
                done.set()
                return
            done.set()
            raise

    # Validate that all is fine after the migrations
    strict_validation(env)


def test_short_form_clusterset():
    # Skip the initial REFRESHCLUSTER so the modules start unaware of the cluster.
    env = Env(shardsCount=3, decodeResponses=True, skipRefreshCluster=True, moduleArgs="ts-topology-events no")
    if env.env != "oss-cluster":
        env.skip()

    number_of_keys = 100
    samples_per_key = 10
    number_of_groups = 10
    keys_per_group = number_of_keys // number_of_groups
    fill_ts_data(env, number_of_keys=number_of_keys, samples_per_key=samples_per_key,
                   label="test", group=lambda i: f"g{i % number_of_groups}")

    conn = env.getConnection(0)

    # Module unaware of the cluster -- QUERYINDEX runs local-only.
    queryindex = conn.execute_command('TS.QUERYINDEX', 'label=test')
    assert 0 < len(queryindex) < number_of_keys, queryindex

    # DMC pattern: short-form CLUSTERSET on one shard; LibMR propagates to peers
    # via CLUSTERSETFROMSHARD on rg.hello / reconnect.
    assert conn.execute_command('timeseries.CLUSTERSET') in ('OK', b'OK')

    # Poll TS.QUERYINDEX until propagation lands -- fan-out goes from local-only
    # (~number_of_keys / shardsCount) to the full set once every shard has been
    # informed via CLUSTERSETFROMSHARD.
    deadline = time.time() + get_timeout()
    while time.time() < deadline:
        queryindex = conn.execute_command('TS.QUERYINDEX', 'label=test')
        if len(queryindex) == number_of_keys:
            break
        time.sleep(0.1)
    else:
        raise AssertionError(
            f'after CLUSTERSET, QUERYINDEX returned {len(queryindex)}/{number_of_keys} '
            f'-- CLUSTERSETFROMSHARD propagation did not converge in time'
        )

    # Slot-routed dispatch via single-group GROUPBY (one slots[] read).
    ((filtered_by, withlabels, samples),) = conn.execute_command(
        'TS.MRANGE', '-', '+', 'FILTER', 'label=test', 'GROUPBY', 'label', 'REDUCE', 'count')
    assert filtered_by == 'label=test'
    assert withlabels == []
    assert len(samples) == samples_per_key
    assert all(int(sample[1]) == number_of_keys for sample in samples)

    # Multi-group GROUPBY (number_of_groups slots[] reads -- exercises slot-routing breadth).
    result = conn.execute_command(
        'TS.MRANGE', '-', '+', 'FILTER', 'label=test', 'GROUPBY', 'group', 'REDUCE', 'count')
    assert len(result) == number_of_groups, result
    for filtered_by, withlabels, samples in result:
        assert filtered_by.startswith('group=')
        assert withlabels == []
        assert len(samples) == samples_per_key
        assert all(int(sample[1]) == keys_per_group for sample in samples)

