# Player advanced stats refresh: add each lineup's events up per season and
# side before the player pairings join, instead of joining every play to every
# paired player first, and read roster names for the refreshed seasons only
# (basketball_test.refresh_player_advanced_stats_for_games,
# sql/functions/refresh_player_advanced_stats_for_games.sql). Rules 2 and 5 of
# docs/sql_query_rules.md; it was the largest temp-file writer of the nightly
# load (230 MB for one game at the server's default work_mem).
#
#   Rscript scripts/apply_player_advanced_refresh.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back,
# at the server's default work_mem: the old (origin/main) and new functions are
# created in pg_temp, each writing to its own pg_temp copy of
# player_advanced_stats_mv, run on one game of each season and on every season,
# and compared row for row; temp written and time come from EXPLAIN ANALYZE.
# Never writes a live table.
#
# CONFIRM_PLAYER_ADVANCED_REFRESH=1 then replaces the live function, only if
# every gate passed (same signature, grants and settings kept; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/refresh_player_advanced_stats_for_games.sql"
fn <- "basketball_test.refresh_player_advanced_stats_for_games("
tab <- "basketball_test.player_advanced_stats_mv"
read_sql <- function(t) gsub("\r", "", paste(t, collapse = "\n"))
new_sql <- read_sql(readLines(F, warn = FALSE, encoding = "UTF-8"))
old_sql <- read_sql(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE))
stopifnot(grepl(fn, new_sql, fixed = TRUE), grepl(fn, old_sql, fixed = TRUE), !identical(new_sql, old_sql))
in_temp <- function(sql, tag) {
  sql <- sub(fn, sprintf("pg_temp.pa_refresh_%s(", tag), sql, fixed = TRUE)
  gsub(tab, sprintf("pg_temp.pa_%s", tag), sql, fixed = TRUE)
}
tw <- function(js) { m <- regmatches(js, regexpr('"Temp Written Blocks": [0-9]+', js)); if (length(m)) as.numeric(sub(".*: ", "", m)) * 8 / 1024 else 0 }
et <- function(js) as.numeric(sub('(?s).*"Execution Time": ([0-9.]+).*', "\\1", js, perl = TRUE)) / 1000

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '600s'"); run("RESET work_mem")
for (tag in c("old", "new")) {
  run(sprintf("CREATE TEMP TABLE pa_%s (LIKE %s INCLUDING DEFAULTS)", tag, tab))
  run(in_temp(if (tag == "old") old_sql else new_sql, tag))
}
one <- function(y) sprintf("ARRAY[(SELECT max(game_id) FROM basketball_test.etl_processed_games WHERE game_year = %d)]::int4[]", y)
sets <- list(list("one 2026-27 game", one(2027)), list("one 2025-26 game", one(2026)),
             list("one 2024-25 game", one(2025)), list("every season", "NULL::int4[]"))
for (r in sets) {
  run("TRUNCATE pg_temp.pa_old, pg_temp.pa_new")
  o <- q("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT pg_temp.pa_refresh_old(%s)", r[[2]])[[1]]
  n <- q("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT pg_temp.pa_refresh_new(%s)", r[[2]])[[1]]
  rows <- q("SELECT (SELECT count(*) FROM pg_temp.pa_old) o, (SELECT count(*) FROM pg_temp.pa_new) n")
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.pa_old EXCEPT ALL SELECT * FROM pg_temp.pa_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.pa_new EXCEPT ALL SELECT * FROM pg_temp.pa_old) x")$n
  gate(rows$o == rows$n && rows$n > 0 && d1 == 0 && d2 == 0,
       sprintf("%s: %s rows, %s old-only, %s new-only", r[[1]], rows$n, d1, d2))
  cat(sprintf("       %s: old %.1f s, %.0f MB temp -> new %.1f s, %.0f MB temp\n", r[[1]], et(o), tw(o), et(n), tw(n)))
}
live <- q("SELECT (SELECT count(*) FROM (SELECT * FROM pg_temp.pa_new EXCEPT ALL SELECT * FROM %s) x) a, (SELECT count(*) FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM pg_temp.pa_new) y) b", tab, tab)
cat(sprintf("       (every season against the live table: %s new-only, %s live-only; nonzero only if the table is stale)\n", live$a, live$b))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_PLAYER_ADVANCED_REFRESH"), "1")) quit(status = 0L)

sig <- "basketball_test.refresh_player_advanced_stats_for_games(int4[])"
acl0 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_sql)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0, acl1)) { run("ROLLBACK"); stop("grants or settings changed - rolled back") }
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged\n")
