#!/usr/bin/env python3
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

"""A real CSE L2 regression; run inside tiflash-cn0 so its MPP log is readable."""

import argparse
import json
from pathlib import Path
import shlex
import subprocess
import time
from urllib.request import Request, urlopen
import uuid


ROWS = 12288  # More than RNColumnarInputStream's 10240-row batch.
PAYLOADS = 24  # Strictly exceeds the default late/early ratio of 10.


def mysql(client, sql):
    result = subprocess.run(
        client + ["--batch", "--raw", "--skip-column-names"],
        input=sql, capture_output=True, text=True, timeout=120,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return [line.split("\t") for line in result.stdout.splitlines()]


def scan_profiles(log, offset, connection_id):
    """Only completed scan tasks from this query's fresh MySQL connection."""
    profiles = {}
    deadline = time.monotonic() + 10
    last_update = time.monotonic()
    while time.monotonic() < deadline:
        with log.open() as stream:
            stream.seek(offset)
            for line in stream:
                if "MPPTaskStatistics.cpp" not in line or "FINISHED" not in line:
                    continue
                # The structured logger wraps the escaped message in an array.
                message, _ = json.JSONDecoder().raw_decode(line[line.index('["'):])
                profile = json.loads(message[0])
                if profile["connection_id"] != connection_id or profile["status"] != "FINISHED":
                    continue
                for executor in profile["executors"]:
                    scan = executor.get("scan_details", {})
                    if scan.get("scan_type") == "columnar":
                        key = (profile["query_tso"], profile["task_id"], executor["id"])
                        if key not in profiles:
                            profiles[key] = scan
                            last_update = time.monotonic()
        # Tasks can finish a little after the client receives the final rows.
        if profiles and time.monotonic() - last_update >= 0.5:
            return list(profiles.values())
        time.sleep(0.1)
    raise AssertionError(f"No completed columnar scan profile for connection {connection_id}")


def http_json(base, path, post=False):
    with urlopen(Request(base + path, method="POST" if post else "GET"), timeout=60) as response:
        body = response.read()
    return None if post else json.loads(body)


def compact_to_l2(args, table):
    """Use the existing CSE test control endpoints; SQL COMPACT targets classic TiFlash."""
    database, name = table.split(".")
    keyspace = http_json(args.pd_url, "/pd/api/v2/keyspaces/SYSTEM")["id"]
    table_id = http_json(args.tidb_status_url, f"/tables/{database}/{name}/regions")["id"]
    params = f"keyspace_id={keyspace}&table_id={table_id}"
    http_json(args.tikv_status_url, "/flush?" + params, post=True)
    deadline = time.monotonic() + 120
    while True:
        status = http_json(args.tikv_status_url, "/kvengine/columnar_status?" + params)
        if status["total"] > 0 and status["ready"] == status["total"]:
            break
        if time.monotonic() >= deadline:
            raise AssertionError(f"Columnar schema did not become ready: {status}")
        time.sleep(1)
    http_json(args.tikv_status_url, "/major-compact?major_compact=true&columnar=true&" + params, post=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mysql-client", default="mysql -h tidb0 -P 4000 -u root")
    parser.add_argument("--tiflash-log", type=Path, default=Path("/log/tiflash.log"))
    parser.add_argument("--pd-url", default="http://pd0:2379")
    parser.add_argument("--tidb-status-url", default="http://tidb0:10080")
    parser.add_argument("--tikv-status-url", default="http://tikv0:20180")
    args = parser.parse_args()
    client = shlex.split(args.mysql_client)
    table = "test.temporal_lm_" + uuid.uuid4().hex[:8]
    payload_names = [f"p{i}" for i in range(PAYLOADS)]
    settings = (
        "SET time_zone='Asia/Singapore'; SET tidb_allow_mpp=1; SET tidb_enforce_mpp=1; "
        "SET tidb_opt_enable_late_materialization=1; "
    )
    # Every pack mixes matches, a timestamp miss, a duration miss, and NULLs.
    # UTC storage must be shifted exactly once on output; negative TIME retains its fraction.
    timestamps = ["'2026-03-01 15:59:59.123456'", "'2026-03-01 16:00:00.123456'",
                  "'2026-03-01 16:00:01.123456'", "NULL"]
    durations = ["'-25:00:00.123456'", "'-25:00:00.123456'", "'26:00:00.123456'", "NULL"]
    # TiDB versions that leave temporal expressions in Selection still need a
    # TableScan pushed filter to enter LM. f is always 1: only the combined
    # temporal predicates can produce the required 75% skip ratio.
    predicate = "f=1 AND ts >= '2026-03-02 00:00:00.123456' AND HOUR(d)=25 AND MICROSECOND(d)=123456"
    query = f"SELECT id,ts,d,{','.join(payload_names)} FROM {table} WHERE {predicate} ORDER BY id"
    expected = [
        [str(i), "2026-03-02 00:00:00.123456", "-25:00:00.123456"]
        + [f"{i}/{p}" for p in range(PAYLOADS)]
        for i in range(ROWS) if i % 4 == 1
    ]
    try:
        mysql(client, f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, ts TIMESTAMP(6), d TIME(6), f BIGINT, "
              + ",".join(f"{name} VARCHAR(32)" for name in payload_names) + ")")
        for begin in range(0, ROWS, 256):
            values = [
                "(" + ",".join(
                    [str(i), timestamps[i % 4], durations[i % 4], "1"]
                    + [f"'{i}/{p}'" for p in range(PAYLOADS)]
                ) + ")"
                for i in range(begin, min(begin + 256, ROWS))
            ]
            mysql(client, f"SET time_zone='+00:00'; INSERT INTO {table} VALUES " + ",".join(values))
        mysql(client, f"ALTER TABLE {table} SET TIFLASH REPLICA 1")
        deadline = time.monotonic() + 120
        while True:
            available = mysql(client, "SELECT available FROM information_schema.tiflash_replica "
                              f"WHERE table_schema='test' AND table_name='{table.split('.')[1]}'")
            if available == [["1"]]:
                break
            if time.monotonic() >= deadline:
                raise AssertionError(f"{table} replica did not become available")
            time.sleep(1)

        baseline = mysql(client, settings + "SET tidb_isolation_read_engines='tikv'; " + query)
        assert baseline == expected, "TiKV differs from explicit temporal/payload expectations"
        # No pushed filter is the existing eligibility fallback. Assert its profile as well.
        offset = args.tiflash_log.stat().st_size
        fallback = mysql(client, settings + "SET tidb_isolation_read_engines='tiflash'; "
                         "SET tidb_opt_enable_late_materialization=0; SELECT CONNECTION_ID(); " + query)
        assert fallback[1:] == expected, "Legacy reader temporal/payload output differs"
        fallback_scans = scan_profiles(args.tiflash_log, offset, int(fallback[0][0]))
        assert all(scan["late_materialization"]["enabled"] == 0 for scan in fallback_scans), fallback_scans
        assert all(scan["late_materialization"]["batches"] == 0 for scan in fallback_scans), fallback_scans
        assert any(scan["late_materialization"]["disable_reason_mask"] & (1 << 3)
                   for scan in fallback_scans), fallback_scans  # NoPushedDownFilter

        # Compaction is asynchronous in CSE. A passing result also requires actual
        # L2 pack reads and selective LM batches, rather than just replica readiness.
        compact_to_l2(args, table)
        deadline = time.monotonic() + 120
        while True:
            offset = args.tiflash_log.stat().st_size
            result = mysql(client, settings + "SET tidb_isolation_read_engines='tiflash'; "
                           "SELECT CONNECTION_ID(); " + query)
            assert result[1:] == expected, "LM reader temporal/payload output differs"
            scans = scan_profiles(args.tiflash_log, offset, int(result[0][0]))
            counters = {name: sum(scan["late_materialization"][name] for scan in scans)
                        for name in ("enabled", "batches", "early_rows", "selected_rows",
                                     "skipped_rows", "late_packs_loaded", "late_rows_gathered",
                                     "probe_disabled")}
            if counters["enabled"] > 0 and counters["late_packs_loaded"] > 0:
                break
            if time.monotonic() >= deadline:
                raise AssertionError(f"L2 LM never activated: {scans}")
            time.sleep(1)
        assert counters["batches"] > 1, counters
        assert counters["early_rows"] == ROWS, counters
        assert counters["selected_rows"] == len(expected), counters
        assert counters["skipped_rows"] == ROWS - len(expected), counters
        assert counters["late_rows_gathered"] > 0, counters
        assert counters["probe_disabled"] == 0, counters
        print("temporal L2 LM: " + json.dumps(counters, sort_keys=True))
        print("TiKV, fallback, and L2 LM returned identical complete temporal/payload rows")
    finally:
        mysql(client, f"DROP TABLE IF EXISTS {table}")


if __name__ == "__main__":
    main()
