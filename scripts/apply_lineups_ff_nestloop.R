# Lineups Four Factors reader without the planner mask: its season and
# filtered paths sum each lineup once instead of by game and then by lineup,
# and SET enable_nestloop = off is dropped
# (basketball_test.fetch_lineups_four_factors,
# sql/functions/fetch_lineups_four_factors.sql). Rule 7 of
# docs/sql_query_rules.md.
#
#   Rscript scripts/apply_lineups_ff_nestloop.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back:
# the old (origin/main) and new readers are created in pg_temp, called with the
# same arguments on every path (season, filtered, clutch), three seasons and
# every lineup size, and compared row for row. Read-only on live tables.
#
# CONFIRM_LINEUPS_FF_NESTLOOP=1 then replaces the live reader (only that
# function; its CSV wrapper is unchanged), only if every gate passed (same
# signature, grants kept, only plan_cache_mode left; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/fetch_lineups_four_factors.sql"
fn <- "basketball_test.fetch_lineups_four_factors("
read_sql <- function(t) gsub("\r", "", paste(t, collapse = "\n"))
inner <- function(t) regmatches(t, regexpr("(?s)CREATE OR REPLACE FUNCTION basketball_test.fetch_lineups_four_factors\\(\n.*?\\$function\\$;", t, perl = TRUE))
new_fn <- inner(read_sql(readLines(F, warn = FALSE, encoding = "UTF-8")))
old_fn <- inner(read_sql(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE)))
stopifnot(length(new_fn) == 1, length(old_fn) == 1, !identical(new_fn, old_fn),
          grepl("\nSET enable_nestloop = off\n", old_fn, fixed = TRUE), !grepl("enable_nestloop", new_fn, fixed = TRUE))

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '120s'")
run(sub(fn, "pg_temp.lf_old(", old_fn, fixed = TRUE)); run(sub(fn, "pg_temp.lf_new(", new_fn, fixed = TRUE))
call <- function(tag, args) {
  t0 <- Sys.time()
  run(sprintf("CREATE TEMP TABLE r_%s AS SELECT * FROM pg_temp.lf_%s(%s)", tag, tag, args))
  as.numeric(difftime(Sys.time(), t0, units = "secs"))
}
cases <- list(c("season", ""), c("home only", ", p_home_away => 'home'"), c("last 10 games", ", p_last_n_games => 10"),
  c("dates", ", p_start_date => make_date(%Y - 1, 12, 1), p_end_date => make_date(%Y, 3, 1)"),
  c("starters off 3-5", ", p_num_starters_off_min => 3"), c("starters, home", ", p_num_starters_def_min => 4, p_home_away => 'away'"),
  c("clutch", ", p_max_margin => 5, p_max_time_remaining => 300"),
  c("clutch + starters", ", p_max_margin => 5, p_max_time_remaining => 300, p_num_starters_off_min => 3"),
  c("team 2 with a player", ", p_team_ids => ARRAY[2], p_player_ids => ARRAY(SELECT player_id FROM basketball_test.lineups_lookup_on WHERE team_id = 2 AND game_year = %Y ORDER BY player_id LIMIT 1)"))
tm <- list(old = 0, new = 0)
for (y in c(2025, 2026, 2027)) for (k in 2:5) for (cs in cases) {
  args <- gsub("%Y", y, sprintf("%d::int2, p_game_year => %d, p_min_poss => 0%s", k, y, cs[2]), fixed = TRUE)
  run("DROP TABLE IF EXISTS pg_temp.r_old, pg_temp.r_new")
  so <- call("old", args); sn <- call("new", args)
  tm$old <- tm$old + so; tm$new <- tm$new + sn
  n <- q("SELECT count(*) n FROM pg_temp.r_new")$n
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.r_old EXCEPT ALL SELECT * FROM pg_temp.r_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.r_new EXCEPT ALL SELECT * FROM pg_temp.r_old) x")$n
  gate(d1 == 0 && d2 == 0 && n > 0, sprintf("%d %d-man %-21s %5s rows, %s old-only, %s new-only | %.2f s -> %.2f s", y, k, cs[1], n, d1, d2, so, sn))
}
cat(sprintf("       all calls: old %.1f s -> new %.1f s\n", tm$old, tm$new))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_LINEUPS_FF_NESTLOOP"), "1")) quit(status = 0L)

sig <- q("SELECT p.oid::regprocedure::text s FROM pg_proc p WHERE p.oid = 'basketball_test.fetch_lineups_four_factors'::regproc")$s
acl0 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_fn)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0$a, acl1$a) || !identical(acl1$c, "{plan_cache_mode=force_custom_plan}")) {
  run("ROLLBACK"); stop("grants changed or a setting other than plan_cache_mode remains - rolled back")
}
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged, was", acl0$c, "now", acl1$c, "\n")
