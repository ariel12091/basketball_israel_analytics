# Sub-lineups stats refresh: read each source once, for the touched teams only,
# add totals up per lineup before they reach the groups, and stack events and
# floor time instead of joining them (basketball_test.refresh_sub_lineups_stats_for_games,
# sql/functions/refresh_sub_lineups_incremental.sql). Drops its
# enable_nestloop = off. Rules 1, 2, 5, 6 and 7 of docs/sql_query_rules.md.
#
#   Rscript scripts/apply_sub_lineups_refresh.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back:
# the old (origin/main) and new functions are created in pg_temp, each writing
# to its own pg_temp copy of sub_lineups_stats, run on several game sets
# (nightly-sized and whole seasons), and compared row for row. Never writes a
# live table.
#
# CONFIRM_SUB_LINEUPS_REFRESH=1 then replaces the live function, only if every
# gate passed (same signature, grants kept; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/refresh_sub_lineups_incremental.sql"
fn <- "basketball_test.refresh_sub_lineups_stats_for_games("
tab <- "basketball_test.sub_lineups_stats"
create_of <- function(t) {
  t <- gsub("\r", "", paste(t, collapse = "\n"))
  regmatches(t, regexpr("(?s)CREATE OR REPLACE FUNCTION basketball_test\\.refresh_sub_lineups_stats_for_games\\(.*?\\$function\\$\\s*;", t, perl = TRUE))
}
new_sql <- create_of(readLines(F, warn = FALSE, encoding = "UTF-8"))
old_sql <- create_of(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE))
stopifnot(length(new_sql) == 1, length(old_sql) == 1, !identical(new_sql, old_sql))
in_temp <- function(sql, tag) {
  sql <- sub(fn, sprintf("pg_temp.sl_refresh_%s(", tag), sql, fixed = TRUE)
  gsub(tab, sprintf("pg_temp.sl_%s", tag), sql, fixed = TRUE)
}

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '900s'")
for (tag in c("old", "new")) {
  run(sprintf("CREATE TEMP TABLE sl_%s (LIKE %s INCLUDING DEFAULTS INCLUDING INDEXES)", tag, tab))
  run(in_temp(if (tag == "old") old_sql else new_sql, tag))
}
call <- function(tag, ids) {
  t0 <- Sys.time()
  n <- q("SELECT pg_temp.sl_refresh_%s(%s) AS n", tag, ids)$n
  list(n = n, s = as.numeric(difftime(Sys.time(), t0, units = "secs")))
}
latest <- function(y, k) sprintf("(SELECT array_agg(game_id) FROM (SELECT DISTINCT game_id FROM basketball_test.lineups_lookup WHERE game_year = %d ORDER BY game_id DESC LIMIT %d) g)", y, k)
season <- function(y) sprintf("(SELECT array_agg(DISTINCT game_id) FROM basketball_test.lineups_lookup WHERE game_year = %d)", y)
sets <- list(
  list("two 2026-27 games (480, 478)", "ARRAY[480, 478]::int4[]"),
  list("latest 3 games of 2025-26", latest(2026, 3)),
  list("latest 3 games of 2024-25", latest(2025, 3)))
for (r in sets) {
  run("TRUNCATE pg_temp.sl_old, pg_temp.sl_new")
  o <- call("old", r[[2]]); n <- call("new", r[[2]])
  gate(o$n == n$n, sprintf("%s: both write %s rows", r[[1]], n$n))
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.sl_old EXCEPT ALL SELECT * FROM pg_temp.sl_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.sl_new EXCEPT ALL SELECT * FROM pg_temp.sl_old) x")$n
  gate(d1 == 0 && d2 == 0 && n$n > 0, sprintf("%s: %s old-only, %s new-only", r[[1]], d1, d2))
  cat(sprintf("       %s: old %.1f s -> new %.1f s\n", r[[1]], o$s, n$s))
}
# Whole seasons: the old function cannot run one (it filled the disk with temp
# files on 2026-12-22), so it runs one game at a time over games chosen to
# cover every team; the new one runs the season in one call.
for (y in c(2027, 2026, 2025)) {
  g <- q("SELECT DISTINCT game_id, team_id FROM basketball_test.lineups_lookup WHERE game_year = %d ORDER BY game_id", y)
  left <- unique(g$team_id); pick <- integer()
  while (length(left)) {
    cover <- tapply(g$team_id %in% left, g$game_id, sum)
    best <- as.integer(names(cover)[which.max(cover)]); pick <- c(pick, best)
    left <- setdiff(left, g$team_id[g$game_id == best])
  }
  run("TRUNCATE pg_temp.sl_old, pg_temp.sl_new")
  t0 <- Sys.time(); for (id in pick) call("old", sprintf("ARRAY[%d]::int4[]", id)); so <- as.numeric(difftime(Sys.time(), t0, units = "secs"))
  n <- call("new", season(y))
  no <- q("SELECT count(*) n FROM pg_temp.sl_old")$n
  gate(no == n$n, sprintf("all of %d: %s rows (old in %d one-game calls)", y, n$n, length(pick)))
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.sl_old EXCEPT ALL SELECT * FROM pg_temp.sl_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.sl_new EXCEPT ALL SELECT * FROM pg_temp.sl_old) x")$n
  gate(d1 == 0 && d2 == 0 && n$n > 0, sprintf("all of %d: %s old-only, %s new-only", y, d1, d2))
  cat(sprintf("       all of %d: old %.1f s over %d calls -> new %.1f s in one\n", y, so, length(pick), n$s))
}
stale <- q("SELECT count(*) n FROM pg_temp.sl_new x JOIN %s l USING (team_id, sub_lineup_hash, game_year) WHERE row(x.*) IS DISTINCT FROM row(l.*)", tab)$n
cat(sprintf("       (2024-25 live rows that differ from the new output: %s; nonzero only if the table is stale)\n", stale))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_SUB_LINEUPS_REFRESH"), "1")) quit(status = 0L)

sig <- "basketball_test.refresh_sub_lineups_stats_for_games(int4[])"
acl0 <- q("SELECT proacl::text a FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_sql)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0$a, acl1$a) || !is.na(acl1$c)) { run("ROLLBACK"); stop("grants changed or a setting remains - rolled back") }
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged, no planner setting\n")
