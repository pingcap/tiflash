# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Control and verify columnar FTS reads on the single-TiKV test cluster.

For inline indexes, pause after wait_table and before the first INSERT.
For ADD FULLTEXT, run the indexed pass first to check the original backfill
and use prepare_backfill to rewrite all rows for the last, unindexed pass.
Resume after the block, once all tables have been checked.

Pass the same table, row predicate and indexed fields to prepare and check.
The predicate should pick some matching rows, leaving other hits indexed.
Specify one text field per index, including WITH PARSER for ambiguous fields.
"""

import fcntl
import json
import os
import re
import shlex
import subprocess
import sys
import time
from contextlib import contextmanager
from urllib.request import urlopen


def mysql(query, timeout=10):
    # run-test.py appends the suite's mysql command (ending in -e) to each func>.
    command = shlex.split(sys.argv[-1])
    # Use the same timezone for TIMESTAMP handles as the backfill fixture.
    output = subprocess.check_output(command + ["set time_zone='+00:00'; " + query], timeout=timeout, encoding="utf-8")
    return [line.split("\t") for line in output.splitlines()[1:]]


def wait_for(description, read, ready):
    deadline = time.monotonic() + 30
    while True:
        state = read()
        if ready(state):
            return state
        if time.monotonic() >= deadline:
            sys.exit(f"Timeout waiting for {description}, last state: {state}")
        time.sleep(0.5)


def tikv():
    [[address]] = mysql("select status_address from information_schema.cluster_info where type='tikv'")
    return f"http://{address}"


def get(url):
    with urlopen(url, timeout=5) as response:
        return json.load(response)


def post(url):
    with urlopen(url, data=b"", timeout=30) as response:
        return response.read().decode()


def set_build(base, enabled):
    switch = str(enabled).lower()
    response = post(f"{base}/build_fts_index?switch={switch}")
    match = re.fullmatch(rf"build fts index: (true|false) -> {switch}", response.strip())
    if not match:
        sys.exit(f"Unexpected build_fts_index response: {response}")
    return match.group(1)


def table_info(base, name):
    [[table_id]] = mysql(
        "select tidb_table_id from information_schema.tables "
        f"where table_schema='test' and table_name='{name}'"
    )
    region_id = mysql(f"show table test.{name} regions")[0][0]
    keyspace = get(f"{base}/kvengine/{region_id}")["keyspace"]
    return table_id, f"keyspace_id={keyspace}&table_id={table_id}"


def wait_tracked(base, name, params):
    # The switch also controls FtsAddIndex. Finish registering every index
    # on every Region before pausing the store, including for multi-table joins.
    # The fixtures name FULLTEXT indexes ft or ft_*. TIDB_INDEXES has one
    # row per column and does not expose the index type.
    indexes = mysql(
        "select distinct index_id from information_schema.tidb_indexes "
        f"where table_schema='test' and table_name='{name}' and key_name regexp '^ft(_|$)'"
    )
    if not indexes:
        sys.exit(f"No FTS indexes found on {name}")
    for (index_id,) in indexes:
        url = f"{base}/kvengine/columnar_status?{params}&index_id={index_id}"
        wait_for(
            f"FTS index {index_id} of {name} to be tracked",
            lambda: get(url),
            lambda s: 0 < s["total"] == s["ready"] == s["fts-index-ready"],
        )


def flush(base, params):
    result = post(f"{base}/flush?{params}")
    if "no regions found" in result:
        sys.exit(result)


def build(base, params):
    set_build(base, True)
    flush(base, params)
    # A Region may have flushed while paused. For an empty MemTable /flush
    # is a no-op, and toggling the switch alone does not reschedule indexing.
    # Refresh compaction priorities without requesting a major compaction.
    post(f"{base}/major-compact?major_compact=false&{params}")


def unindexed_rows(table, field):
    # With no matching postings, only unindexed rows reach MVCC. SingleDocument
    # rejects them afterwards. This works even when tables share a Region.
    plan = mysql(
        "set session tidb_isolation_read_engines='tiflash'; "
        f"explain analyze format='row' select 1 from {table} where fts_match_word('zzzzzzzz', {field})"
    )
    # EXPLAIN ANALYZE columns start with id, estRows, actRows, task, access
    # object, execution info and operator info.
    scans = [(rows, stats) for _, _, rows, _, _, stats, info, *_ in plan if "ftsIndex:" in info]
    if len(scans) != 1 or scans[0][0] != "0":
        sys.exit(f"Expected one FTS scan with no hits on {table} ({field}), got {plan}")
    match = re.search(r"columnar_scan:\{[^}]*mvcc_output_rows:(\d+)", scans[0][1])
    if not match:
        sys.exit(f"Missing columnar MVCC statistics: {scans[0]}")
    return int(match.group(1))


def rewrite(table, column, predicate):
    # A no-op UPDATE is optimized away. Prefix non-NULL values and mark NULL
    # separately, then restore the original values within the same transaction.
    mysql(
        f"begin; update {table} set {column}=ifnull(concat('x',{column}),'n') where {predicate}; "
        f"update {table} set {column}=if({column}='n',null,substring({column},2)) "
        f"where {predicate}; commit"
    )


def check_paths(action, phase, name, predicate, *fields):
    # Inline indexes were paused before INSERT. Preserve the first read after DDL.
    if action == "prepare" and phase == "unindexed":
        return

    table = f"test.{name}"
    [[total, selected]] = mysql(f"select count(*), sum({predicate}) from {table}")
    total, selected = int(total), int(selected)
    if not fields or not 0 < selected < total:
        sys.exit(f"Expected a proper subset of {table} to rewrite, got {selected}/{total}")
    expected = {"unindexed": total, "indexed": 0, "mixed": selected}[phase]

    preparing = action != "check"
    if preparing and phase == "indexed":
        base = tikv()
        _, params = table_info(base, name)
        if action == "prepare_backfill":
            wait_tracked(base, name, params)
        build(base, params)
    elif preparing:
        # Already queued jobs cannot include versions committed after we pause.
        set_build(tikv(), False)
        rewrite(table, fields[0].split()[0], predicate if phase == "mixed" else "true")

    for field in fields:
        description = f"{table} ({field}) {phase}: expected {expected}/{total} unindexed rows"
        if preparing and phase == "indexed":
            wait_for(description, lambda: unindexed_rows(table, field), lambda n: n == 0)
        else:
            actual = unindexed_rows(table, field)
            if actual != expected:
                sys.exit(f"{description}, got {actual}")


def check_isolated_region(action):
    base = tikv()
    name = "fts_ci_paths"
    table_id, params = table_info(base, name)
    bounds = [f"t_{table_id}_r_1", f"t_{table_id}_r_10001"]
    regions = mysql(f"show table test.{name} regions")
    ids = [int(row[0]) for row in regions if row[1:3] == bounds]
    if len(ids) != 1:
        sys.exit(f"Expected one Region with bounds {bounds}, got {regions}")
    region_id = ids[0]

    def region():
        return get(f"{base}/kvengine/{region_id}")

    def matches(s):
        if s["id"] != region_id or not s["active"] or not s["flushed"]:
            return False
        if s["mem-table-count"] != 1 or s["mem-table-size"] or s["unconverted-l0-count"]:
            return False
        files = sum(level["num-files"] for level in s["fts-levels"])
        keys = sum(level["pk-total"] for level in s["fts-levels"])
        columnar = sum(level["num-files"] for level in s["columnar-levels"])
        if action == "tracked":
            return files == 0 and keys == 0
        if action == "unindexed":
            return columnar > 0 and files == 0 and keys == 0
        # Only the four initial physical versions may enter the index.
        return files > 0 and keys == 4

    if action == "tracked":
        wait_tracked(base, name, params)
        set_build(base, False)
    elif action == "build":
        build(base, params)
    elif action == "indexed":
        set_build(base, False)
    else:
        # Exercise early flush deterministically in both paused phases.
        flush(base, params)
    wait_for(f"{action} Region {region_id}", region, matches)


def main(action, *args):
    if action == "enable":
        print(set_build(tikv(), True))
    elif action == "restore":
        set_build(tikv(), args[0] == "true")
    elif action == "resume":
        set_build(tikv(), True)
    elif action == "pause":
        base = tikv()
        for name in args:
            _, params = table_info(base, name)
            wait_tracked(base, name, params)
        set_build(base, False)
    elif action in ("prepare", "prepare_backfill", "check"):
        check_paths(action, *args)
    elif action in ("tracked", "unindexed", "build", "indexed", "mixed"):
        check_isolated_region(action)
    else:
        sys.exit(f"Unknown FTS action: {action}")


@contextmanager
def fts_state_lock(*, restore=False):
    lock_path = os.environ.get("FTS_STATE_LOCK")
    if not lock_path:
        yield
        return

    # Wait for any active helper before restoring the switch. Unlinking under
    # the lock also stops a late helper that already opened the file.
    with open(lock_path, "r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if os.fstat(lock.fileno()).st_nlink == 0:
            sys.exit("FTS test already finished")
        if restore:
            os.unlink(lock_path)
        yield


if __name__ == "__main__":
    action, *args = sys.argv[1:-1]
    with fts_state_lock(restore=action == "restore"):
        main(action, *args)
