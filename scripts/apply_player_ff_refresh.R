# Player Four Factors per-game refresh: build player-lineup pairings only for
# the refreshed games' team-seasons, and stack the floor-time slices with the
# event slices instead of joining them back
# (basketball_test.refresh_player_four_factors_by_game_for_games,
# sql/functions/refresh_player_four_factors_by_game_for_games.sql).
# Rules 2 and 5 of docs/sql_query_rules.md.
#
#   Rscript scripts/apply_player_ff_refresh.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back:
# the old (origin/main) and new functions are created in pg_temp, each writing
# to its own pg_temp copy of player_four_factors_by_game (their call to
# refresh_player_onoff_totals_by_game_for_games, unchanged, is left out), run
# on several game sets, and compared row for row. Never writes a live table.
#
# CONFIRM_PLAYER_FF_REFRESH=1 then replaces the live function, only if every
# gate passed (same signature, grants kept; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/refresh_player_four_factors_by_game_for_games.sql"
fn <- "basketball_test.refresh_player_four_factors_by_game_for_games("
tab <- "basketball_test.player_four_factors_by_game"
perform <- "  PERFORM basketball_test.refresh_player_onoff_totals_by_game_for_games(game_ids);\n"
read_sql <- function(t) gsub("\r", "", paste(t, collapse = "\n"))
new_sql <- read_sql(readLines(F, warn = FALSE, encoding = "UTF-8"))
old_sql <- read_sql(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE))
stopifnot(grepl(fn, new_sql, fixed = TRUE), grepl(fn, old_sql, fixed = TRUE), !identical(new_sql, old_sql),
          grepl(perform, new_sql, fixed = TRUE), grepl(perform, old_sql, fixed = TRUE))
in_temp <- function(sql, tag) {
  sql <- sub(fn, sprintf("pg_temp.pf_refresh_%s(", tag), sql, fixed = TRUE)
  sql <- sub(perform, "", sql, fixed = TRUE)
  gsub(tab, sprintf("pg_temp.pf_%s", tag), sql, fixed = TRUE)
}

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '600s'")
for (tag in c("old", "new")) {
  run(sprintf("CREATE TEMP TABLE pf_%s (LIKE %s INCLUDING DEFAULTS)", tag, tab))
  run(in_temp(if (tag == "old") old_sql else new_sql, tag))
}
call <- function(tag, ids) {
  t0 <- Sys.time()
  n <- q("SELECT pg_temp.pf_refresh_%s(%s) AS n", tag, ids)$n
  list(n = n, s = as.numeric(difftime(Sys.time(), t0, units = "secs")))
}
latest <- function(y, k) sprintf("(SELECT array_agg(game_id) FROM (SELECT DISTINCT game_id FROM basketball_test.lineups_lookup WHERE game_year = %d ORDER BY game_id DESC LIMIT %d) g)", y, k)
sets <- list(
  list("two 2026-27 games (480, 478)", "ARRAY[480, 478]::int4[]"),
  list("latest 3 games of 2025-26", latest(2026, 3)),
  list("latest 3 games of 2024-25", latest(2025, 3)),
  list("latest 30 games of 2026-27", latest(2027, 30)),
  list("latest 30 games of 2025-26", latest(2026, 30)),
  list("latest 30 games of 2024-25", latest(2025, 30)))
for (r in sets) {
  run("TRUNCATE pg_temp.pf_old, pg_temp.pf_new")
  o <- call("old", r[[2]]); n <- call("new", r[[2]])
  gate(o$n == n$n, sprintf("%s: both write %s rows", r[[1]], n$n))
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.pf_old EXCEPT ALL SELECT * FROM pg_temp.pf_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.pf_new EXCEPT ALL SELECT * FROM pg_temp.pf_old) x")$n
  gate(d1 == 0 && d2 == 0 && n$n > 0, sprintf("%s: %s old-only, %s new-only", r[[1]], d1, d2))
  cat(sprintf("       %s: old %.1f s -> new %.1f s\n", r[[1]], o$s, n$s))
}
live <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.pf_new EXCEPT ALL SELECT * FROM %s WHERE game_id IN (SELECT game_id FROM pg_temp.pf_new)) x", tab)$n
cat(sprintf("       (rows of the last set not in the live table: %s; nonzero only if the table is stale)\n", live))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_PLAYER_FF_REFRESH"), "1")) quit(status = 0L)

sig <- "basketball_test.refresh_player_four_factors_by_game_for_games(int4[])"
acl0 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_sql)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0, acl1)) { run("ROLLBACK"); stop("grants or settings changed - rolled back") }
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged\n")
