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

"""FTS checks that require keeping a connection across errors or other writes."""

import re
import shlex
import signal
import subprocess
import sys
from contextlib import contextmanager, suppress

from index_state import fts_state_lock


def on_timeout(signum, frame):
    # Unwind both sessions so each one can reap its mysql process.
    sys.exit("Timed out waiting for FTS mysql sessions")


@contextmanager
def session(engines):
    # run-test.py supplies the suite's mysql command ending in -e. Read from
    # stdin instead. --force keeps the statement alive after the expected 1221.
    cmd = shlex.split(sys.argv[-1])
    if cmd.pop() != "-e":
        sys.exit("Expected mysql command ending in -e")
    cmd.extend(["--batch", "--raw", "--skip-column-names", "--unbuffered", "--force", "test"])
    client = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, encoding="utf-8")
    try:
        def check(sql, expected=(), error=None):
            # A marker lets the writer wait for the reader without sleeps.
            client.stdin.write(sql + ";\nselect 'fts_done';\n")
            client.stdin.flush()
            rows = []
            for line in client.stdout:
                if line == "fts_done\n":
                    break
                rows.append(line.rstrip("\n"))
            else:
                sys.exit(f"mysql stopped during {sql}: {rows}")
            if error is not None:
                if len(rows) == 1 and re.match(f"ERROR {error} ", rows[0]):
                    return
            elif rows == list(expected):
                return
            sys.exit(f"{sql}: expected {error or expected}, got {rows}")

        check(f"set session tidb_isolation_read_engines='{engines}'")
        yield check
        client.stdin.close()
        client.wait(timeout=3)
    finally:
        # A blocked query may never read EOF. Popen.__exit__ would wait forever.
        if client.poll() is None:
            client.kill()
            client.wait(timeout=3)
        client.stdout.close()
        with suppress(BrokenPipeError):
            client.stdin.close()


def reprepare():
    with session("tikv,tiflash,tidb") as check:
        check("prepare lookup_fts from 'select id from fts_ci_reprepare "
              "where fts_match_word(''needle'',body) and tenant=? order by id'")
        check("set @tenant=7")
        execute = "execute lookup_fts using @tenant"
        check(execute, ["1"])
        check("alter table fts_ci_reprepare drop index ft")
        check(execute, error=1221)
        check("update fts_ci_reprepare set body='other' where id=1")
        check("insert into fts_ci_reprepare values (4,7,'needle')")
        check("alter table fts_ci_reprepare add fulltext index ft(body)")
        check(execute, ["4"])
        check("set @tenant=8")
        check(execute, ["3"])
        check("deallocate prepare lookup_fts")


def visibility():
    with session("tikv") as writer, session("tiflash") as reader:
        stable = "2\tstable token\t200"
        initial = "1\tcommit token\t10"
        updated = "1\tupdated token\t20"
        projected = "1\tupdated token\t21"
        select = "select id,body,payload from fts_ci_txn"

        def verify(row):
            for term in ("token", "commit", "updated", "rollback"):
                hits = [r for r in (row, stable) if r and term in r.split("\t")[1].split()]
                reader(f"{select} where fts_match_word('{term}',body) order by id", hits)

        committed = None
        for sql, staged, end in [
            ("insert into fts_ci_txn values (1,'commit token',10)", initial, "commit"),
            ("update fts_ci_txn set body='rollback token',payload=11 where id=1", "1\trollback token\t11", "rollback"),
            ("update fts_ci_txn set body='updated token',payload=20 where id=1", updated, "commit"),
            ("update fts_ci_txn set payload=21 where id=1", projected, "commit"),
            ("delete from fts_ci_txn where id=1", None, "rollback"),
            ("delete from fts_ci_txn where id=1", None, "commit"),
            ("insert into fts_ci_txn values (1,'rollback token',30)", "1\trollback token\t30", "rollback"),
        ]:
            writer("begin")
            writer(sql)
            writer(select + " order by id", [staged, stable] if staged else [stable])
            verify(committed)
            writer(end)
            if end == "commit":
                committed = staged
            verify(committed)

        # An RR reader must retain the original view across the other commit.
        reader("set session tx_isolation='REPEATABLE-READ'")
        reader("begin")
        verify(None)
        writer("insert into fts_ci_txn values (1,'commit token',10)")
        verify(None)
        reader("commit")
        verify(initial)


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, on_timeout)
    signal.alarm(90)
    try:
        with fts_state_lock():
            {"reprepare": reprepare, "visibility": visibility}[sys.argv[1]]()
    finally:
        signal.alarm(0)
