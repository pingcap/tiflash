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

"""Check FTS TopK against the unlimited, unsorted scores in each fixture."""

import math
import re
import sys

from index_state import fts_state_lock, mysql


def search(table, term="needle"):
    match = f"fts_match_word('{term}', body)"
    return f"select id, {match} as s from test.fts_ci_rank_{table} where {match}"


def read_hits(sql):
    rows = mysql("set session tidb_isolation_read_engines='tiflash'; " + sql)
    hits = []
    seen = set()
    for key, value in rows:
        key, value = int(key), float(value)
        if key in seen or not math.isfinite(value) or value <= 0:
            sys.exit(f"Duplicate ID or invalid score ({key}, {value}) for {sql}")
        seen.add(key)
        hits.append((key, value))
    return hits


def full_ranking(sql, ids):
    # A full scan that loses hits must not become the reference for a short page.
    hits = read_hits(sql)
    diff = set(ids).symmetric_difference(key for key, _ in hits)
    if diff:
        sys.exit(f"{sql}: {len(diff)} missing or unexpected IDs, including {min(diff)}")
    return sorted(hits, key=lambda hit: (-hit[1], hit[0]))


def compare(sql, got, expected, scores=None):
    if len(got) != len(expected):
        sys.exit(f"{sql}: got {len(got)} hits, expected {len(expected)}")
    for i, ((key, score), (want_key, want_score)) in enumerate(zip(got, expected)):
        # Without an ID tie-breaker any member of the same score tier is legal.
        if scores is None:
            valid = key == want_key
        else:
            valid = key in scores and math.isclose(score, scores[key], rel_tol=1e-6)
        if not valid or not math.isclose(score, want_score, rel_tol=1e-6):
            sys.exit(f"{sql}: row {i + 1} got ({key}, {score}), expected ({want_key}, {want_score})")


def page(sql, ranking, limit, offset):
    query = f"{sql} order by s desc, id limit {limit} offset {offset}"
    compare(query, read_hits(query), ranking[offset:offset + limit])


def topk(sql, ranking, limits=(100,)):
    scores = dict(ranking)
    for k in limits:
        page(sql, ranking, k, 0)
        query = f"{sql} order by s desc limit {k}"
        compare(query, read_hits(query), ranking[:k], scores)


def tiers(table):
    sql = search(table)
    ranking = full_ranking(sql, range(7000))
    if ranking[4999][1] <= ranking[5000][1] or any(key >= 5000 for key, _ in ranking[:5000]):
        sys.exit(f"{table}: expected IDs 0..4999 to outrank all other hits")

    # QRY-043. The gate column is absent from the index. Apply its filter
    # on the client for the reference so an early LIMIT cannot affect both.
    filtered = sql + " and mod(gate, 2) = 1"
    plan = mysql("set session tidb_isolation_read_engines='tiflash'; "
                 f"explain format='brief' {filtered} order by s desc limit 100")
    lines = [" ".join(row) for row in plan]
    scans = [line for line in lines if re.search(r"mpp\[tiflash\].*\b(ftsIndex|textSearch):", line)]
    if len(scans) != 1 or not any(re.search(r"Selection.*mod\(", line, re.I) for line in lines):
        sys.exit(f"Expected one FTS scan and a residual MOD filter, got {plan}")
    topk(filtered, ranking[5000:])


def surviving(table):
    sql = search(table)
    topk(sql, full_ranking(sql, range(5000, 7000)), (10, 100, 1000))


def mixed_pages(table):
    sql = search(table)
    ranking = full_ranking(sql, range(5000, 7000))
    for limit in (10, 100, 1000):
        page(sql, ranking, limit, 0)
    # The residual condition is true for every surviving hit.
    topk(sql + " and mod(gate, 2) = 1", ranking, (10, 100, 1000))


def skew():
    # Independently check the matching keys in each of the four Regions.
    for term, ranges in [
        ("needle", [(2, 2500), (2504, 2800), (5010, 7500), (8500, 10000)]),
        ("rareword", [(0, 2), (2500, 2504), (5000, 5010), (7500, 8500)]),
    ]:
        sql = search("skew", term)
        ids = (key for start, stop in ranges for key in range(start, stop))
        topk(sql, full_ranking(sql, ids), (10, 100, 1000))


def ties():
    sql = search("ties")
    ranking = full_ranking(sql, range(1025))
    if ranking[0][1] != ranking[-1][1]:
        sys.exit("Expected all 1025 documents to tie")
    for offset in range(0, 1025, 128):
        page(sql, ranking, 128, offset)


def deep():
    sql = search("deep")
    ranking = full_ranking(sql, range(12053))
    for offset in (10000, 12000, 12052, 12053, 13000):
        page(sql, ranking, 100, offset)


def rebuild():
    sql = search("versions")
    before = full_ranking(sql, range(2048))
    topk(sql, before)
    mysql("alter table test.fts_ci_rank_versions drop index ft", timeout=60)
    mysql("alter table test.fts_ci_rank_versions add fulltext index ft(body) with parser standard", timeout=60)
    # The fixture was fully indexed before DROP and has no concurrent writes.
    # ADD waits for historical backfill, so check the first read without polling.
    after = full_ranking(sql, range(2048))
    compare("after rebuilding ft", after, before)
    topk(sql, after)


def historical():
    sql = search("history")
    before = full_ranking(sql, range(2048))
    [[ts]] = mysql("begin; select @@tidb_current_ts; commit")
    if int(ts) <= 0:
        sys.exit(f"Invalid snapshot timestamp: {ts}")
    mysql("update test.fts_ci_rank_history set body='other' where id < 256")
    mysql("delete from test.fts_ci_rank_history where id between 256 and 511")
    current = full_ranking(sql, range(512, 2048))
    topk(sql, current)
    # mysql() starts a fresh client, so pin the timestamp on every old read.
    old_sql = f"set @@tidb_snapshot='{ts}'; " + sql
    old = full_ranking(old_sql, range(2048))
    compare(f"snapshot {ts}", old, before)
    topk(old_sql, old)
    page(sql, current, 100, 0)


if __name__ == "__main__":
    checks = {
        "tiers": tiers,
        "surviving": surviving,
        "mixed_pages": mixed_pages,
        "skew": skew,
        "ties": ties,
        "deep": deep,
        "rebuild": rebuild,
        "historical": historical,
    }
    with fts_state_lock():
        checks[sys.argv[1]](*sys.argv[2:-1])
