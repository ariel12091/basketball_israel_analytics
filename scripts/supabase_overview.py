"""Supabase project overview: disk, server load and database health.

Read-only. Two sources:
  * the Supabase Management API, with SUPABASE_ACCESS_TOKEN (a personal access
    token with read-only "Disk config", "Logs" and project read access): disk
    size and free space, autoscale limits, service health, and the server's
    CPU, memory and disk I/O from the Metrics API (two samples 30 s apart);
  * the database itself, with the PG_* login the nightly loads use, in a
    read-only session: sizes, WAL, connections, temporary files, cache hit
    rate, the slowest statements and the largest tables.

Prints Markdown to stdout and appends it to $GITHUB_STEP_SUMMARY when set.
Exits 1 when the disk has less than FAIL_BELOW_FREE_PCT percent free (default
15) or the disk figures could not be read, so a workflow can stop before heavy
work. Never prints the token or the database password.

Project ref: SUPABASE_PROJECT_REF, else taken from PG_USER ("postgres.<ref>")
or PG_HOST ("db.<ref>.supabase.co").
"""

import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

API = "https://api.supabase.com"
OUT = []


def out(line=""):
    OUT.append(line)


def gb(n):
    return f"{n / 1024**3:.1f} GB"


def project_ref():
    ref = os.environ.get("SUPABASE_PROJECT_REF", "").strip()
    if ref:
        return ref
    m = re.match(r"^postgres\.([a-z0-9]{20})$", os.environ.get("PG_USER", "").strip())
    if m:
        return m.group(1)
    m = re.match(r"^db\.([a-z0-9]{20})\.supabase\.co$", os.environ.get("PG_HOST", "").strip())
    return m.group(1) if m else None


def api_get(path, token, text=False):
    req = urllib.request.Request(API + path, headers={
        "Authorization": "Bearer " + token,
        "Accept": "text/plain" if text else "application/json",
        "User-Agent": "supabase-overview",
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            body = r.read().decode("utf-8")
            return (body if text else json.loads(body)), None
    except urllib.error.HTTPError as e:
        return None, f"HTTP {e.code}"
    except Exception as e:  # network, JSON
        return None, type(e).__name__


# ---------------------------------------------------------------- Prometheus
SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)')
LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def parse_metrics(text):
    rows = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = SAMPLE.match(line)
        if not m:
            continue
        try:
            v = float(m.group(4))
        except ValueError:
            continue
        rows.append((m.group(1), dict(LABEL.findall(m.group(3) or "")), v))
    return rows


def pick(rows, name, **want):
    return [(l, v) for n, l, v in rows if n == name
            and l.get("service_type", "db") == "db"
            and all(l.get(k) == x for k, x in want.items())]


def total(rows, name, keep=lambda l: True, **want):
    return sum(v for l, v in pick(rows, name, **want) if keep(l))


def real_disk(l):
    return not re.match(r"^(loop|ram|sr|dm-)", l.get("device", ""))


def server_section(token, ref):
    out("## Server (Metrics API, beta)")
    t0 = time.time()
    a, err = api_get(f"/v1/projects/{ref}/analytics/endpoints/metrics", token, text=True)
    if err:
        out(f"- metrics unavailable ({err}); the token needs read-only Logs access")
        out()
        return
    time.sleep(30)
    b, err = api_get(f"/v1/projects/{ref}/analytics/endpoints/metrics", token, text=True)
    dt = max(time.time() - t0, 1.0)
    a = parse_metrics(a)
    if err:
        b = None
    else:
        b = parse_metrics(b)

    mem_t = total(a, "node_memory_MemTotal_bytes")
    mem_a = total(a, "node_memory_MemAvailable_bytes")
    if mem_t:
        out(f"- memory: {gb(mem_t - mem_a)} used of {gb(mem_t)} ({100 * (mem_t - mem_a) / mem_t:.0f}%)")
    swap_t = total(a, "node_memory_SwapTotal_bytes")
    if swap_t:
        swap_f = total(a, "node_memory_SwapFree_bytes")
        out(f"- swap: {gb(swap_t - swap_f)} used of {gb(swap_t)}")
    loads = [pick(a, f"node_load{k}") for k in (1, 5, 15)]
    ncpu = len({l.get("cpu") for l, _ in pick(a, "node_cpu_seconds_total", mode="idle")})
    if all(loads):
        out(f"- load average 1/5/15 min: {loads[0][0][1]:.2f} / {loads[1][0][1]:.2f} / {loads[2][0][1]:.2f}"
            + (f" on {ncpu} CPU" + ("s" if ncpu > 1 else "") if ncpu else ""))
    for l, v in pick(a, "node_filesystem_size_bytes"):
        if l.get("fstype") in ("tmpfs", "overlay") or v < 1024**3:
            continue
        av = [x for ll, x in pick(a, "node_filesystem_avail_bytes") if ll.get("mountpoint") == l.get("mountpoint")]
        if av:
            out(f"- filesystem {l.get('mountpoint')}: {gb(v - av[0])} used of {gb(v)}, {gb(av[0])} free")
    if b:
        def d(name, **w):
            return total(b, name, **w) - total(a, name, **w)
        busy = sum(d("node_cpu_seconds_total", mode=m) for m in
                   ("user", "system", "iowait", "irq", "softirq", "nice", "steal"))
        idle = d("node_cpu_seconds_total", mode="idle")
        if busy + idle > 0:
            iow = d("node_cpu_seconds_total", mode="iowait")
            out(f"- CPU over the last {dt:.0f} s: {100 * busy / (busy + idle):.0f}% busy"
                f" ({100 * iow / (busy + idle):.0f}% waiting on disk)")
        rd = sum(v for l, v in pick(b, "node_disk_read_bytes_total") if real_disk(l)) - \
            sum(v for l, v in pick(a, "node_disk_read_bytes_total") if real_disk(l))
        wr = sum(v for l, v in pick(b, "node_disk_written_bytes_total") if real_disk(l)) - \
            sum(v for l, v in pick(a, "node_disk_written_bytes_total") if real_disk(l))
        ops = sum(v for n in ("node_disk_reads_completed_total", "node_disk_writes_completed_total")
                  for l, v in pick(b, n) if real_disk(l)) - \
            sum(v for n in ("node_disk_reads_completed_total", "node_disk_writes_completed_total")
                for l, v in pick(a, n) if real_disk(l))
        out(f"- disk I/O over the last {dt:.0f} s: read {rd / dt / 1024**2:.1f} MB/s,"
            f" write {wr / dt / 1024**2:.1f} MB/s, {ops / dt:.0f} IOPS")
    restarts = pick(a, "postgresql_restarts_total")
    if restarts:
        out(f"- Postgres restarts counted: {restarts[0][1]:.0f}")
    out()


# ---------------------------------------------------------------- API section
def api_section(token, ref, fail_pct):
    ok = True
    out("## Disk (Management API)")
    attrs, err = api_get(f"/v1/projects/{ref}/config/disk", token)
    if attrs and isinstance(attrs.get("attributes"), dict):
        at = attrs["attributes"]
        extra = f", {at['throughput_mibps']} MiB/s" if at.get("throughput_mibps") else ""
        out(f"- provisioned: {at.get('size_gb')} GB {at.get('type', '')}, {at.get('iops')} IOPS{extra}")
    elif err:
        out(f"- disk attributes unavailable ({err})")
    util, err = api_get(f"/v1/projects/{ref}/config/disk/util", token)
    if util and isinstance(util.get("metrics"), dict):
        m = util["metrics"]
        size, used, avail = m["fs_size_bytes"], m["fs_used_bytes"], m["fs_avail_bytes"]
        free_pct = 100 * avail / size if size else 0
        out(f"- used {gb(used)} of {gb(size)}; **{gb(avail)} free ({free_pct:.0f}%)** at {util.get('timestamp', '?')}")
        if free_pct < fail_pct:
            out(f"- **LOW: under {fail_pct:.0f}% free.** Do not start heavy work.")
            ok = False
    else:
        out(f"- disk use unavailable ({err}); the token needs read-only Disk config access")
        ok = False
    auto, err = api_get(f"/v1/projects/{ref}/config/disk/autoscale", token)
    if isinstance(auto, dict) and auto:
        out("- autoscale: " + ", ".join(f"{k} {v}" for k, v in auto.items()))
    out()

    out("## Services")
    names = ["db", "pooler", "rest", "auth", "storage", "realtime"]
    health, err = api_get(f"/v1/projects/{ref}/health?services=" + ",".join(names), token)
    if not isinstance(health, list):  # the docs show both list forms
        health, err = api_get(f"/v1/projects/{ref}/health?" + "&".join("services=" + s for s in names), token)
    if isinstance(health, list):
        for s in health:
            mark = "ok" if s.get("healthy") else "NOT HEALTHY"
            out(f"- {s.get('name')}: {mark} ({s.get('status', '')})")
    else:
        out(f"- health unavailable ({err})")
    out()
    return ok


# ---------------------------------------------------------------- database
DB_SQL = r"""
\pset footer off
\pset format aligned
SET default_transaction_read_only = on;
SET statement_timeout = '20s';
\echo '### Size'
SELECT pg_size_pretty(pg_database_size(current_database())) AS database,
       (SELECT pg_size_pretty(sum(size)) FROM pg_ls_waldir()) AS wal,
       (SELECT count(*) FROM pg_ls_tmpdir()) AS temp_files_now;
\echo '### Connections'
SELECT coalesce(usename, '(background)') AS role, coalesce(state, '-') AS state, count(*) AS n,
       max(now() - xact_start)::interval(0) AS oldest_transaction
  FROM pg_stat_activity GROUP BY 1, 2 ORDER BY 3 DESC;
SELECT setting AS max_connections FROM pg_settings WHERE name = 'max_connections';
\echo '### Since the statistics were reset'
SELECT stats_reset::timestamp(0) AS since,
       round(100.0 * blks_hit / nullif(blks_hit + blks_read, 0), 1) AS cache_hit_pct,
       pg_size_pretty(blks_read * 8192) AS read_from_disk,
       pg_size_pretty(temp_bytes) AS temp_written, temp_files,
       deadlocks, xact_rollback AS rollbacks
  FROM pg_stat_database WHERE datname = current_database();
\echo '### WAL archiver and replication slots'
SELECT archived_count, failed_count, last_failed_time::timestamp(0) FROM pg_stat_archiver;
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
  FROM pg_replication_slots;
\echo '### Slowest statements by total time (pg_stat_statements)'
SELECT calls, round(mean_exec_time)::int AS mean_ms, round(total_exec_time / 1000)::int AS total_s,
       pg_size_pretty(temp_blks_written * 8192) AS temp,
       left(regexp_replace(query, '\s+', ' ', 'g'), 90) AS query
  FROM extensions.pg_stat_statements
 WHERE query !~* '^(begin|commit|set|show|deallocate|discard)'
 ORDER BY total_exec_time DESC LIMIT 10;
\echo '### Largest tables'
SELECT n.nspname AS schema, c.relname AS name,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS total,
       s.n_dead_tup AS dead_rows, s.last_autovacuum::timestamp(0) AS last_autovacuum
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
 WHERE c.relkind IN ('r', 'm') AND n.nspname NOT IN ('pg_catalog', 'information_schema')
 ORDER BY pg_total_relation_size(c.oid) DESC LIMIT 10;
"""


def db_section():
    out("## Database")
    need = ["PG_HOST", "PG_USER", "PG_PASS", "PG_DB"]
    if not all(os.environ.get(k) for k in need):
        out("- skipped: PG_HOST, PG_USER, PG_PASS and PG_DB are not all set")
        out()
        return
    env = dict(os.environ,
               PGHOST=os.environ["PG_HOST"], PGPORT="5432", PGDATABASE=os.environ["PG_DB"],
               PGUSER=os.environ["PG_USER"], PGPASSWORD=os.environ["PG_PASS"],
               PGSSLMODE=os.environ.get("PG_SSLMODE", "require"), PGCONNECT_TIMEOUT="20",
               PGAPPNAME="supabase-overview")
    psql = os.environ.get("PSQL", "psql")
    try:
        r = subprocess.run([psql, "-X", "-q", "-v", "ON_ERROR_STOP=0", "-f", "-"],
                           input=DB_SQL, capture_output=True, text=True, env=env, timeout=180)
    except Exception as e:
        out(f"- psql failed to run ({type(e).__name__})")
        out()
        return
    block = []
    for line in r.stdout.splitlines():
        if line.startswith("### "):
            if block:
                out("```"); OUT.extend(block); out("```")
                block = []
            out(line)
        elif line.strip():
            block.append(line)
    if block:
        out("```"); OUT.extend(block); out("```")
    errs = [l for l in r.stderr.splitlines() if "ERROR" in l]
    for e in errs[:5]:
        out(f"- query error: {e.strip()[:200]}")
    out()


def main():
    fail_pct = float(os.environ.get("FAIL_BELOW_FREE_PCT", "15"))
    token = os.environ.get("SUPABASE_ACCESS_TOKEN", "").strip()
    ref = project_ref()
    out(f"# Supabase overview ({time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())})")
    out()
    ok = True
    if not token or not ref:
        out("## Disk (Management API)")
        out("- skipped: " + ("SUPABASE_ACCESS_TOKEN is not set" if not token else "project ref unknown"))
        out()
        ok = False
    else:
        ok = api_section(token, ref, fail_pct)
        server_section(token, ref)
    if os.environ.get("SKIP_DB") != "1":
        db_section()
    text = "\n".join(OUT) + "\n"
    sys.stdout.write(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write(text)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
