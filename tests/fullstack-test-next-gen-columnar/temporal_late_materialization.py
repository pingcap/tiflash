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

"""Compare complete temporal results through real columnar L2 and TiKV readers.

Run against a disposable, already running columnar compose project:
  python3 temporal_late_materialization.py --project PROJECT --output OUTPUT_DIR

The TiFlash profile must set columnar_l2_late_materialization_min_late_to_early_ratio
and columnar_l2_late_materialization_min_selection_skip_ratio to zero for this
small regression dataset. The test fails if LM or L2 payload reads are absent.
The TiKV status API must support /flush and /major-compact. No host ports or
Python database packages are needed; the MySQL client runs on the compose network.
"""

import argparse
import hashlib
import json
import re
import subprocess
import time
from pathlib import Path


def run(command, **kwargs):
    result = subprocess.run(command, capture_output=True, text=True, **kwargs)
    if result.returncode:
        raise RuntimeError(f"Command failed ({command}): {result.stderr}")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--mysql-image", default="mysql:8.3")
    parser.add_argument("--keyspace-id", type=int, default=16777214)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    containers = run(
        [
            "docker",
            "ps",
            "-q",
            "--filter",
            f"label=com.docker.compose.project={args.project}",
            "--filter",
            "label=com.docker.compose.service=tiflash-cn0",
        ]
    ).split()
    assert len(containers) == 1, "Expected one running TiFlash compute container"
    compute = containers[0]
    mysql = [
        "docker",
        "run",
        "--rm",
        "-i",
        "--pull=never",
        "--network",
        f"{args.project}_default",
        "--entrypoint",
        "mysql",
        args.mysql_image,
        "-h",
        "tidb0",
        "-P",
        "4000",
        "-u",
        "root",
        "--batch",
        "--raw",
        "--skip-column-names",
    ]

    def sql(statement):
        return run(mysql, input=statement, timeout=120)

    def status(path):
        return run(
            [
                "docker",
                "exec",
                compute,
                "curl",
                "--fail",
                "--silent",
                "--show-error",
                "--max-time",
                "60",
                "-X",
                "POST",
                "http://tikv0:20180" + path,
            ],
            timeout=65,
        )

    def log():
        return run(["docker", "exec", compute, "cat", "/log/tiflash.log"], timeout=30)

    def statistics(text):
        scans = []
        for line in text.splitlines():
            if "MPPTaskStatistics.cpp" not in line:
                continue
            match = re.search(r'\[("(?:\\.|[^"\\])*")\]', line)
            if match:
                task = json.loads(json.loads(match[1]))
                for executor in task.get("executors", []):
                    scan = executor.get("scan_details", {})
                    if "late_materialization" in scan:
                        scans.append(scan["late_materialization"])
        return {
            key: sum(scan.get(key, 0) for scan in scans)
            for key in {key for scan in scans for key in scan}
        }

    # Each payload contains its row identity; full result equality detects shifted
    # gathers, independently sized string packs, nullable values, and output casts.
    payloads = [f"p{i}" for i in range(16)]
    columns = ", ".join(f"{name} VARCHAR(256)" for name in payloads)
    values = ", ".join(
        f"IF(MOD(n+{i},17)=0,NULL,CONCAT(n,':{i}:',REPEAT('x',MOD(n*{i+1},173))))"
        for i in range(len(payloads))
    )
    sql(
        f"""
        CREATE DATABASE temporal_lm_regression;
        USE temporal_lm_regression;
        SET time_zone='+00:00';
        CREATE TABLE temporal (
            id BIGINT PRIMARY KEY, ts TIMESTAMP(6) NULL,
            d0 TIME(0) NULL, d4 TIME(4) NULL, d6 TIME(6) NULL, {columns});
        CREATE TABLE digits (n INT PRIMARY KEY);
        INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7);
        INSERT INTO temporal
        SELECT n,
            IF(MOD(n,11)=0,NULL,TIMESTAMPADD(MICROSECOND,MOD(n,64)*1000001,
                '2026-03-01 16:00:00')),
            IF(MOD(n,7)=0,NULL,IF(MOD(n,2)=0,'-700:10:10','700:11:11')),
            IF(MOD(n,5)=0,NULL,IF(MOD(n,2)=0,'-25:10:10.1234','25:11:11.9876')),
            IF(MOD(n,3)=0,NULL,IF(MOD(n,2)=0,'-26:10:10.123456','26:11:11.987654')),
            {values}
        FROM (SELECT a.n+8*b.n+64*c.n+512*d.n+4096*e.n AS n
              FROM digits a,digits b,digits c,digits d,digits e) numbers;
        ALTER TABLE temporal SET TIFLASH REPLICA 1;
        ANALYZE TABLE temporal ALL COLUMNS;
    """
    )
    table_id = int(
        sql(
            """
        SELECT TIDB_TABLE_ID FROM information_schema.TABLES
        WHERE TABLE_SCHEMA='temporal_lm_regression' AND TABLE_NAME='temporal';
    """
        ).strip()
    )
    # A table-scoped manual columnar major compaction makes the L2 precondition
    # deterministic instead of relying on production file-size thresholds.
    for attempt in range(60):
        available = sql(
            """
            SELECT AVAILABLE FROM information_schema.TIFLASH_REPLICA
            WHERE TABLE_SCHEMA='temporal_lm_regression' AND TABLE_NAME='temporal';
        """
        ).strip()
        if available == "1":
            break
        time.sleep(1)
    assert available == "1", "Columnar replica did not become available"
    print(
        status(f"/flush?keyspace_id={args.keyspace_id}&table_id={table_id}"),
        flush=True,
    )
    print(
        status(
            f"/major-compact?major_compact=true&columnar=true"
            f"&keyspace_id={args.keyspace_id}&table_id={table_id}"
        ),
        flush=True,
    )

    projection = ",".join(["id", "ts", "d0", "d4", "d6"] + payloads)
    cases = {
        "timestamp": ("Asia/Singapore", "ts >= '2026-03-02 00:00:31.000031'"),
        "fixed_offset": ("-05:30", "ts < '2026-03-01 10:30:16.000016'"),
        "duration0": ("Asia/Singapore", "d0 < '00:00:00'"),
        "duration4": ("Asia/Singapore", "d4 > '25:11:11.9875'"),
        "duration6": ("Asia/Singapore", "d6 < '-26:10:10.123455'"),
        "nullable": ("Asia/Singapore", "d4 IS NULL OR ts IS NULL"),
        "combined": (
            "Asia/Singapore",
            "ts >= '2026-03-02 00:00:16' AND d4 < '00:00:00' AND MOD(id,7)=1",
        ),
        # HOUR is deliberately not a min/max predicate, so rough filtering cannot
        # discard every pack before the exact selection sees these empty batches.
        "empty": ("Asia/Singapore", "d4 < '00:00:00' AND HOUR(d0)=500"),
    }
    # The status endpoint acknowledges the compaction request before its output
    # becomes visible. Probe the real reader until it can load deferred L2 packs.
    for attempt in range(60):
        before = len(log())
        sql(
            f"""
            USE temporal_lm_regression;
            SET time_zone='Asia/Singapore', tidb_allow_mpp=1, tidb_enforce_mpp=1,
                tidb_isolation_read_engines='tiflash', tidb_opt_enable_late_materialization=1;
            SELECT {projection} FROM temporal WHERE {cases['timestamp'][1]} ORDER BY id;
        """
        )
        if statistics(log()[before:]).get("late_packs_loaded", 0) > 0:
            break
        time.sleep(1)
    else:
        raise AssertionError("Manual compaction did not produce a usable L2 reader")

    evidence = {}
    for name, (zone, predicate) in cases.items():
        query = f"SELECT {projection} FROM temporal WHERE {predicate} ORDER BY id"
        results = {}
        for mode in ("on", "off", "tikv"):
            session = f"""
                USE temporal_lm_regression;
                SET time_zone='{zone}', tidb_allow_mpp=1;
                SET tidb_enforce_mpp={int(mode != 'tikv')},
                    tidb_isolation_read_engines='{'tikv' if mode == 'tikv' else 'tiflash'}',
                    tidb_opt_enable_late_materialization={int(mode == 'on')};
            """
            plan = sql(session + "EXPLAIN " + query)
            (args.output / f"{name}-{mode}.plan").write_text(plan)
            if mode == "on" and name in ("combined", "empty"):
                assert "Selection_" in plan and "pushed down filter:" in plan, (
                    name,
                    "Expected both Selection and TableScan predicates",
                    plan,
                )
            before = len(log())
            result = sql(session + query)
            results[mode] = result
            (args.output / f"{name}-{mode}.tsv").write_text(result)
            if mode != "tikv":
                for attempt in range(30):
                    records = log()[before:]
                    metrics = statistics(records)
                    if metrics:
                        break
                    time.sleep(1)
                (args.output / f"{name}-{mode}.log").write_text(records)
                assert metrics, (name, mode, "Missing scan statistics")
                if mode == "off":
                    assert metrics.get("enabled", 0) == 0, (name, mode, metrics)
                    assert metrics.get("batches", 0) == 0, (name, mode, metrics)
                    continue
                assert metrics.get("enabled", 0) > 0, (name, "LM not enabled", metrics)
                assert metrics.get("batches", 0) > 1, (
                    name,
                    "No multiple batches",
                    metrics,
                )
                if name == "empty":
                    assert metrics.get("empty_batches", 0) > 0, metrics
                    assert metrics.get("late_packs_loaded", 0) == 0, metrics
                    assert not result
                else:
                    assert metrics.get("late_packs_loaded", 0) > 0, (
                        name,
                        "No L2 packs",
                        metrics,
                    )
                    assert metrics.get("late_rows_gathered", 0) > 0, metrics
                    assert result, (name, "Unexpected empty result")
                evidence[name] = {
                    "rows": len(result.splitlines()),
                    "sha256": hashlib.sha256(result.encode()).hexdigest(),
                    "late_materialization": metrics,
                }
        assert (
            results["on"] == results["off"] == results["tikv"]
        ), f"{name}: complete results differ"
        print(name, json.dumps(evidence[name], sort_keys=True), flush=True)
    (args.output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(
        "PASS: complete ordered LM-on / LM-off / TiKV results match for all cases",
        flush=True,
    )


if __name__ == "__main__":
    main()
