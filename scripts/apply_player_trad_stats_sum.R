# Player Stats season rows from the per-game table: compute_player_traditional_stats
# (sql/functions/compute_player_traditional_stats.sql) adds up
# basketball_test.player_traditional_by_game instead of re-reading every play
# of the season, which held 260k rows in one shared step and wrote ~115 MB of
# temp files per season at the server's default work_mem. Rules 4 and 5 of
# docs/sql_query_rules.md.
#
#   Rscript scripts/apply_player_trad_stats_sum.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back,
# at the server's default work_mem: the old (origin/main) and new functions are
# created in pg_temp and compared row for row on each season and on every
# season; temp written and time come from EXPLAIN ANALYZE. Never writes a
# live table.
#
# CONFIRM_PLAYER_TRAD_STATS_SUM=1 then replaces the live function, only if
# every gate passed (same signature, grants and settings kept; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/compute_player_traditional_stats.sql"
fn <- "basketball_test.compute_player_traditional_stats("
read_sql <- function(t) gsub("\r", "", paste(t, collapse = "\n"))
new_sql <- read_sql(readLines(F, warn = FALSE, encoding = "UTF-8"))
old_sql <- read_sql(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE))
stopifnot(grepl(fn, new_sql, fixed = TRUE), grepl(fn, old_sql, fixed = TRUE), !identical(new_sql, old_sql))
in_temp <- function(sql, tag) sub(fn, sprintf("pg_temp.pts_%s(", tag), sql, fixed = TRUE)
tw <- function(js) { m <- regmatches(js, regexpr('"Temp Written Blocks": [0-9]+', js)); if (length(m)) as.numeric(sub(".*: ", "", m)) * 8 / 1024 else 0 }
et <- function(js) as.numeric(sub('(?s).*"Execution Time": ([0-9.]+).*', "\\1", js, perl = TRUE)) / 1000

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '600s'"); run("RESET work_mem")
run(in_temp(old_sql, "old")); run(in_temp(new_sql, "new"))
for (yrs in c("ARRAY[2027]", "ARRAY[2026]", "ARRAY[2025]", "NULL")) {
  arg <- paste0(yrs, "::int4[]")
  o <- q("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM pg_temp.pts_old(%s)", arg)[[1]]
  n <- q("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM pg_temp.pts_new(%s)", arg)[[1]]
  r <- q("SELECT (SELECT count(*) FROM pg_temp.pts_old(%1$s)) o, (SELECT count(*) FROM pg_temp.pts_new(%1$s)) n,
          (SELECT count(*) FROM (SELECT * FROM pg_temp.pts_old(%1$s) EXCEPT ALL SELECT * FROM pg_temp.pts_new(%1$s)) x) d1,
          (SELECT count(*) FROM (SELECT * FROM pg_temp.pts_new(%1$s) EXCEPT ALL SELECT * FROM pg_temp.pts_old(%1$s)) x) d2", arg)
  gate(r$o == r$n && r$n > 0 && r$d1 == 0 && r$d2 == 0,
       sprintf("%s: %s rows, %s old-only, %s new-only", yrs, r$n, r$d1, r$d2))
  cat(sprintf("       %s: old %.1f s, %.0f MB temp -> new %.2f s, %.0f MB temp\n", yrs, et(o), tw(o), et(n), tw(n)))
}
live <- q("SELECT (SELECT count(*) FROM (SELECT * FROM pg_temp.pts_new(NULL) EXCEPT ALL SELECT * FROM basketball_test.player_traditional_stats_mv) x) a,
                  (SELECT count(*) FROM (SELECT * FROM basketball_test.player_traditional_stats_mv EXCEPT ALL SELECT * FROM pg_temp.pts_new(NULL)) y) b")
cat(sprintf("       (every season against the live table: %s new-only, %s live-only; nonzero only if the table is stale)\n", live$a, live$b))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_PLAYER_TRAD_STATS_SUM"), "1")) quit(status = 0L)

sig <- "basketball_test.compute_player_traditional_stats(int4[])"
acl0 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_sql)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0, acl1)) { run("ROLLBACK"); stop("grants or settings changed - rolled back") }
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged\n")
