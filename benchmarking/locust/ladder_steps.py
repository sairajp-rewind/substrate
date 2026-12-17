# Copyright 2026 The Agent Substrate Authors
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

"""Per-step rows for stats.jsonl from a ladder run (shapes/ladder_shape.py).

stats.jsonl's other rows cover the whole run, so they blend every step of a
ladder. This reads each step's start and end from the runner's log and
queries Prometheus over the step's steady window: from SETTLE seconds after
the step starts, as boomer reads a new target rate within 10 s, to TAIL
seconds before it ends. Each step becomes one `ladder_step_NNN` row.

Like the server telemetry, this is additive: runner.py logs a failure here
and keeps the locust measurements.
"""

import json
import re
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, TextIO

# Seconds trimmed from each end of a step.
SETTLE = 30
TAIL = 5

STEP_RE = re.compile(
    r"\[locust\] \[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+\].*"
    r"Ladder step (\d+)/(\d+): users=(\d+).*target_rps=([\d.]+|unchanged)"
)
DONE_RE = re.compile(r"\[locust\] \[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+\].*Ladder complete")


def _ts(s: str) -> int:
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def steps(lines: Iterable[str]) -> list[dict[str, Any]]:
    """The ladder's steps from runner log lines, each with its start and end
    as Unix seconds. A step ends where the next starts; the last ends at
    "Ladder complete", or is None if the log has no such line. A step logged
    with target_rps=unchanged keeps the previous step's rate, None before
    any step sets one."""
    out: list[dict[str, Any]] = []
    done = None
    for line in lines:
        if m := STEP_RE.search(line):
            rps = out[-1]["target_rps"] if out else None
            if m[5] != "unchanged":
                rps = float(m[5])
            out.append({"step": int(m[2]), "users": int(m[4]),
                        "target_rps": rps, "start": _ts(m[1])})
        elif m := DONE_RE.search(line):
            done = _ts(m[1])
    for i, s in enumerate(out):
        s["end"] = out[i + 1]["start"] if i + 1 < len(out) else done
    return out


# Seconds a query may take, so an unreachable Prometheus fails the summary
# instead of hanging the runner.
QUERY_TIMEOUT_S = 30


def _get_json(url: str) -> Any:
    with urllib.request.urlopen(url, timeout=QUERY_TIMEOUT_S) as r:
        return json.load(r)


# Not server_telemetry.py's helper, which turns a failed query into an empty
# result: a step's row must fail instead of carrying a gap.
def query(prom: str, q: str, t: int) -> list[dict[str, Any]]:
    url = f"{prom.rstrip('/')}/api/v1/query?" + urllib.parse.urlencode({"query": q, "time": t})
    data = _get_json(url)
    if data.get("status") != "success":
        raise RuntimeError(f"{q}: {data}")
    return data["data"]["result"]


def scalar(prom: str, q: str, t: int) -> float | None:
    """The query's first value, or None if it has none or it is NaN."""
    r = query(prom, q, t)
    if not r:
        return None
    v = float(r[0]["value"][1])
    return None if v != v else v


def by_label(prom: str, q: str, t: int, label: str) -> dict[str, float]:
    return {r["metric"].get(label, ""): float(r["value"][1]) for r in query(prom, q, t)}


# TODO: separate the test's metrics from the harness. summarize() and
# memory() hardcode the cold resume test's queries (its request names,
# containers and database), so each new ladder test means another copy.
# The test should declare the metrics it reports, leaving this module the
# step windows and the queries' execution.
def _delta_histogram(
    prom: str, metric: str, selector: str, t0: int, t1: int, scale: float = 1.0
) -> dict[str, float | None]:
    """Quantiles, mean, and count over [t0, t1] by subtracting @ t0 vectors so
    series born inside the window do not lose their first sample under increase()."""
    buckets = f"{metric}_bucket{selector}"
    s_sel = f"{metric}_sum{selector}"
    c_sel = f"{metric}_count{selector}"
    now_b = f"sum by (le) ({buckets})"
    then_b = f"sum by (le) ({buckets} @ {t0})"

    def q(expr: str) -> float | None:
        return scalar(prom, expr, t1)

    def pct(quantile: float) -> float | None:
        v = q(f"histogram_quantile({quantile}, {now_b} - ({then_b} or {now_b} * 0))")
        return None if v is None else v * scale

    ds = q(f"sum({s_sel}) - (sum({s_sel} @ {t0}) or vector(0))")
    dc = q(f"sum({c_sel}) - (sum({c_sel} @ {t0}) or vector(0))")
    mean = None if ds is None or dc is None or dc <= 0 else (ds / dc) * scale
    return {
        "p50_ms": pct(0.5),
        "p90_ms": pct(0.9),
        "p95_ms": pct(0.95),
        "p99_ms": pct(0.99),
        "mean_ms": mean,
        "count": dc,
    }


def _prefixed(prefix: str, stats: dict[str, float | None], *, include_count: bool = True) -> dict[str, float | None]:
    out = {
        f"{prefix}_p50_ms": stats["p50_ms"],
        f"{prefix}_p90_ms": stats["p90_ms"],
        f"{prefix}_p95_ms": stats["p95_ms"],
        f"{prefix}_p99_ms": stats["p99_ms"],
        f"{prefix}_mean_ms": stats["mean_ms"],
    }
    if include_count:
        out[f"{prefix}_count"] = stats["count"]
    return out


def openfga_table_stats(prom: str, t: int) -> dict[str, float | None]:
    """Point-in-time OpenFGA tuple/changelog row and dead-tuple counts from postgres_exporter."""
    return {
        "pg_tuple_live_tuples": scalar(prom, 'sum(pg_stat_user_tables_n_live_tup{datname="atepg",relname="tuple"})', t),
        "pg_tuple_dead_tuples": scalar(prom, 'sum(pg_stat_user_tables_n_dead_tup{datname="atepg",relname="tuple"})', t),
        "pg_changelog_live_tuples": scalar(prom, 'sum(pg_stat_user_tables_n_live_tup{datname="atepg",relname="changelog"})', t),
        "pg_changelog_inserts": scalar(prom, 'sum(pg_stat_user_tables_n_tup_ins{datname="atepg",relname="changelog"})', t),
    }


def summarize(prom: str, s: dict[str, Any]) -> dict[str, Any]:
    """One step's throughput, latency, CPU, authz, and Postgres figures over its
    steady window [start + SETTLE, end - TAIL], plus CreateActor setup latency
    and authz write duration over [start, end - TAIL]."""
    t0 = s["start"]
    a, b = t0 + SETTLE, s["end"] - TAIL
    secs = b - a
    d = f"{secs}s"
    req = 'locust_requests_total{name="%s",status="%s"}'
    hist = 'histogram_quantile(%s, sum by (le) (increase(%s_bucket{name="%s"%s}[%s])))'
    mean = ('sum(increase(%s_sum{name="%s"%s}[%s]))'
            '/sum(increase(%s_count{name="%s"%s}[%s]))')
    cpu = 'sum(increase(container_cpu_usage_seconds_total{namespace="ate-system",container="%s"}[%s]))/%d'
    thr = ('sum(increase(container_cpu_cfs_throttled_periods_total{namespace="ate-system",container="ate-api-server"}[%s]))'
           '/sum(increase(container_cpu_cfs_periods_total{namespace="ate-system",container="ate-api-server"}[%s]))')
    pg_conns = 'avg_over_time(sum(pg_stat_activity_count{datname="atepg"%s})[%s:15s])'
    client, server = "locust_request_duration_milliseconds", "locust_server_duration_milliseconds"
    ok = ',status="success"'

    def q(expr: str) -> float | None:
        return scalar(prom, expr, b)

    def latency(metric: str, name: str, extra: str, quantile: float) -> float | None:
        return q(hist % (quantile, metric, name, extra, d))

    def mean_ms(metric: str, name: str, extra: str) -> float | None:
        return q(mean % (metric, name, extra, d, metric, name, extra, d))

    per_replica = by_label(
        prom,
        f'sum by (pod) (increase(container_cpu_usage_seconds_total{{namespace="ate-system",container="ate-api-server"}}[{d}]))/{secs}',
        b, "pod")
    out = {
        "step": s["step"],
        "users": s["users"],
        "target_rps": s["target_rps"],
        "window": [a, b],
        "resume_rps": q(f"sum(increase({req % ('ResumeActorCold', 'success')}[{d}]))/{secs}"),
        "pause_rps": q(f"sum(increase({req % ('SuspendActorAsync', 'success')}[{d}]))/{secs}"),
        "failures": by_label(prom, f'sum by (name) (increase(locust_requests_total{{status="failure"}}[{d}]))', b, "name"),
        "resume_client_p50_ms": latency(client, "ResumeActorCold", ok, 0.5),
        "resume_client_p90_ms": latency(client, "ResumeActorCold", ok, 0.9),
        "resume_client_p99_ms": latency(client, "ResumeActorCold", ok, 0.99),
        "resume_server_p50_ms": latency(server, "ResumeActorCold", "", 0.5),
        "resume_server_p90_ms": latency(server, "ResumeActorCold", "", 0.9),
        "resume_server_p95_ms": latency(server, "ResumeActorCold", "", 0.95),
        "resume_server_p99_ms": latency(server, "ResumeActorCold", "", 0.99),
        "pause_client_p50_ms": latency(client, "SuspendActorAsync", ok, 0.5),
        "pause_client_p90_ms": latency(client, "SuspendActorAsync", ok, 0.9),
        "pause_client_p99_ms": latency(client, "SuspendActorAsync", ok, 0.99),
        "pause_server_p50_ms": latency(server, "SuspendActorAsync", "", 0.5),
        "pause_server_p90_ms": latency(server, "SuspendActorAsync", "", 0.9),
        "pause_server_p95_ms": latency(server, "SuspendActorAsync", "", 0.95),
        "pause_server_p99_ms": latency(server, "SuspendActorAsync", "", 0.99),
        "resume_client_mean_ms": mean_ms(client, "ResumeActorCold", ok),
        "resume_server_mean_ms": mean_ms(server, "ResumeActorCold", ""),
        "pause_client_mean_ms": mean_ms(client, "SuspendActorAsync", ok),
        "pause_server_mean_ms": mean_ms(server, "SuspendActorAsync", ""),
        "ateapi_cores": q(cpu % ("ate-api-server", d, secs)),
        # Each replica's cores, busiest first.
        "ateapi_cores_per_replica": sorted(per_replica.values(), reverse=True),
        "ateapi_throttled_ratio": q(thr % (d, d)),
        "postgres_cores": q(cpu % ("postgres", d, secs)),
        # On the fake data plane this is fake-atelet, which runs in atelet's
        # DaemonSet under atelet's container name.
        "atelet_cores": q(cpu % ("atelet", d, secs)),
        "pg_active_conns": q(pg_conns % (',state="active"', d)),
        "pg_conns": q(pg_conns % ("", d)),
        "pg_commits_per_s": q(f'sum(increase(pg_stat_database_xact_commit{{datname="atepg"}}[{d}]))/{secs}'),
        "pg_lock_wait_conns": q(pg_conns % (',state="active",wait_event_type="Lock"', d)),
        "pg_walwrite_wait_conns": q(pg_conns % (',state="active",wait_event="WALWrite"', d)),
        "openfga_db_queries_per_s": q(f'sum(increase(openfga_datastore_query_count_sum{{job="ate-api-server"}}[{d}]))/{secs}'),
    }
    out.update(_prefixed(
        "create_server",
        _delta_histogram(prom, server, '{name="CreateActor"}', t0, b, scale=1.0),
        include_count=False,
    ))
    out.update(_prefixed(
        "create_rpc_server",
        _delta_histogram(
            prom,
            "rpc_server_call_duration_seconds",
            '{job="ate-api-server",rpc_method="substrate.ateapi.v1.Control/CreateActor"}',
            t0,
            b,
            scale=1000.0,
        ),
    ))
    out.update(_prefixed(
        "authz_write",
        _delta_histogram(
            prom,
            "ate_authz_write_duration_seconds",
            '{job="ate-api-server",ate_authz_object_type="actor"}',
            t0,
            b,
            scale=1000.0,
        ),
    ))
    out.update(memory(prom, d, secs, b))
    out.update(openfga_cache(prom, d, secs, b))
    out.update(authz_check_metrics(prom, d, secs, b))
    out.update(openfga_table_stats(prom, b))
    return out


def authz_check_metrics(prom: str, d: str, secs: int, b: int) -> dict[str, Any]:
    """OpenFGA Check latency (ms) and rate from ateapi's OTel histogram
    ate.authz.check.duration (exported as ate_authz_check_duration_seconds)."""
    metric = "ate_authz_check_duration_seconds"
    sel = '{job="ate-api-server"}'

    def pct_ms(q: float) -> float | None:
        v = scalar(prom, f"histogram_quantile({q}, sum by (le) (increase({metric}_bucket{sel}[{d}])))", b)
        return None if v is None else v * 1000.0

    dur_sum = scalar(prom, f"sum(increase({metric}_sum{sel}[{d}]))", b)
    dur_cnt = scalar(prom, f"sum(increase({metric}_count{sel}[{d}]))", b)
    return {
        "authz_check_p50_ms": pct_ms(0.5),
        "authz_check_p90_ms": pct_ms(0.9),
        "authz_check_p95_ms": pct_ms(0.95),
        "authz_check_p99_ms": pct_ms(0.99),
        "authz_check_mean_ms": (
            None if dur_sum is None or dur_cnt is None or dur_cnt == 0
            else (dur_sum / dur_cnt) * 1000.0
        ),
        "authz_checks_per_s": None if dur_cnt is None else dur_cnt / secs,
    }


def openfga_cache(prom: str, d: str, secs: int, b: int) -> dict[str, Any]:
    """OpenFGA Check query-cache and tuple iterator-cache hit ratios, lookup
    rates, and cached item count over the step's window."""
    cnt = 'sum(increase(openfga_%s_cache_%s_count{job="ate-api-server"}[%s]))'
    check_hit = scalar(prom, cnt % ("check", "hit", d), b)
    check_tot = scalar(prom, cnt % ("check", "total", d), b)
    tuples_hit = scalar(prom, cnt % ("tuples", "hit", d), b)
    tuples_tot = scalar(prom, cnt % ("tuples", "total", d), b)
    # OpenFGA writes the shared Theine EstimatedSize() under whichever entity
    # label was last written, so take max by pod across check/tuple entities
    # before summing across replicas to avoid 2x double-counting and authz_model.
    items = scalar(
        prom,
        f'sum(max by (pod) (avg_over_time(openfga_cache_item_count{{job="ate-api-server",entity=~"check_response|tuple_iterator"}}[{d}])))',
        b,
    )
    return {
        "openfga_check_cache_hit_ratio": (
            None if check_hit is None or check_tot is None or check_tot == 0
            else check_hit / check_tot
        ),
        "openfga_check_cache_lookups_per_s": (
            None if check_tot is None else check_tot / secs
        ),
        "openfga_tuples_cache_hit_ratio": (
            None if tuples_hit is None or tuples_tot is None or tuples_tot == 0
            else tuples_hit / tuples_tot
        ),
        "openfga_tuples_cache_lookups_per_s": (
            None if tuples_tot is None else tuples_tot / secs
        ),
        "openfga_cache_items": items,
    }


def summarize_teardown(prom: str, start_ts: int, end_ts: int) -> dict[str, Any]:
    """Server-side DeleteActor RPC, authz write/check latency, and Postgres
    table counts over the post-ladder shutdown window [start_ts, end_ts]."""
    out: dict[str, Any] = {
        "window_start": start_ts,
        "window_end": end_ts,
    }
    out.update(_prefixed(
        "delete_server",
        _delta_histogram(
            prom,
            "rpc_server_call_duration_seconds",
            '{job="ate-api-server",rpc_method="substrate.ateapi.v1.Control/DeleteActor"}',
            start_ts,
            end_ts,
            scale=1000.0,
        ),
    ))
    out.update(_prefixed(
        "delete_authz_write",
        _delta_histogram(
            prom,
            "ate_authz_write_duration_seconds",
            '{job="ate-api-server",ate_authz_object_type="actor"}',
            start_ts,
            end_ts,
            scale=1000.0,
        ),
    ))
    out.update(_prefixed(
        "delete_authz_check",
        _delta_histogram(
            prom,
            "ate_authz_check_duration_seconds",
            '{job="ate-api-server",ate_authz_relation="can_delete"}',
            start_ts,
            end_ts,
            scale=1000.0,
        ),
    ))
    out.update(openfga_table_stats(prom, end_ts))
    return out


def memory(prom: str, d: str, secs: int, b: int) -> dict[str, Any]:
    """Memory over the step's window: peak working set and RSS in MiB, the
    share of time stalled on memory (PSI), and Postgres's buffer cache hits."""
    ws = 'container_memory_working_set_bytes{namespace="ate-system",container="%s"}'
    rss = 'container_memory_rss{namespace="ate-system",container="%s"}'
    psi = 'rate(container_pressure_memory_waiting_seconds_total{namespace="ate-system",container="%s"}[%s])'
    blks = 'sum(increase(pg_stat_database_blks_%s{datname="atepg"}[%s]))'

    def mib(q: str) -> float | None:
        v = scalar(prom, q, b)
        return None if v is None else v / (1024 * 1024)

    hit, read = scalar(prom, blks % ("hit", d), b), scalar(prom, blks % ("read", d), b)
    return {
        # The largest replica's peak, and all replicas' mean together.
        "ateapi_mem_ws_max_mib": mib(f'max(max_over_time({ws % "ate-api-server"}[{d}]))'),
        "ateapi_mem_ws_total_mib": mib(f'sum(avg_over_time({ws % "ate-api-server"}[{d}]))'),
        "ateapi_mem_rss_max_mib": mib(f'max(max_over_time({rss % "ate-api-server"}[{d}]))'),
        "ateapi_mem_psi": scalar(prom, f'max({psi % ("ate-api-server", d)})', b),
        "postgres_mem_ws_mib": mib(f'max(max_over_time({ws % "postgres"}[{d}]))'),
        "postgres_mem_rss_mib": mib(f'max(max_over_time({rss % "postgres"}[{d}]))'),
        "postgres_mem_psi": scalar(prom, f'max({psi % ("postgres", d)})', b),
        "pg_cache_hit_ratio": None if hit is None or read is None or hit + read == 0 else hit / (hit + read),
        "pg_blks_read_per_s": None if read is None else read / secs,
    }


def stats_record(summary: dict[str, Any], timestamp: str, tag: str,
                 test_name: str) -> dict[str, Any]:
    """A step's summary as a stats.jsonl row, its measurements flattened to
    scalars like every other row's."""
    nested = ("step", "window", "failures", "ateapi_cores_per_replica")
    m = {k: v for k, v in summary.items() if k not in nested}
    m["window_start"], m["window_end"] = summary["window"]
    m["ateapi_cores_busiest_replica"] = max(summary["ateapi_cores_per_replica"], default=None)
    for name, n in summary["failures"].items():
        m[f"failures_{name}"] = n
    return {
        "timestamp": timestamp,
        "tag": tag,
        "test_name": test_name,
        "metric": f"ladder_step_{summary['step']:03d}",
        "measurements": m,
    }


def append_ladder_steps(jsonl_path: Path, log_path: Path, prom_url: str,
                        timestamp: str, tag: str, test_name: str,
                        logs: TextIO, run_end_ts: int | None = None) -> int:
    """Append a row per measurable ladder step in the runner log at
    log_path to jsonl_path, plus a ladder_teardown row when run_end_ts is
    provided, and return how many step rows were written. A run that is no
    ladder has none. Every step is queried before any row is written, so a
    failed query leaves no partial ladder."""
    with open(log_path, errors="replace") as f:
        ladder = steps(f)
    rows = []
    last_end = None
    for s in ladder:
        if s["end"] is None:
            _log(logs, f"Ladder step {s['step']} has no end in the log; skipped")
            continue
        last_end = s["end"]
        if s["end"] - s["start"] <= SETTLE + TAIL:
            _log(logs, f"Ladder step {s['step']} lasts {s['end'] - s['start']}s, too short "
                       f"for a steady window after trimming {SETTLE + TAIL}s; skipped")
            continue
        rows.append(stats_record(summarize(prom_url, s), timestamp, tag, test_name))
    teardown_row = None
    if rows and run_end_ts is not None and last_end is not None:
        teardown_end = max(run_end_ts + 15, last_end + 15)
        teardown_row = {
            "timestamp": timestamp,
            "tag": tag,
            "test_name": test_name,
            "metric": "ladder_teardown",
            "measurements": summarize_teardown(prom_url, last_end, teardown_end),
        }
    if rows:
        with open(jsonl_path, "a", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")
            if teardown_row is not None:
                f.write(json.dumps(teardown_row) + "\n")
    return len(rows)


def _log(logs: TextIO, msg: str) -> None:
    print(msg, flush=True)
    logs.write(msg + "\n")
    logs.flush()
