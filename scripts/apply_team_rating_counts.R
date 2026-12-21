# Store what Israeli Team Ratings sums, once per game, team and starters split
# (team_rating_counts_by_game), and read it outside clutch windows.
#
# Dry run by default: everything is built in pg_temp and rolled back; the site's
# tables are only read. CONFIRM_TEAM_RATING_COUNTS=1 then creates the table with
# its grants and replaces the reader, only if every gate passed. Afterwards run
# the read-only security audit (scripts/apply_db_security.R without CONFIRM).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "  ok     " else "  FAILED ", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
sql_file <- function(...) paste(readLines(file.path("sql", ...), warn = FALSE, encoding = "UTF-8"), collapse = "\n")
NEW <- "(get_team_ratings_dynamic|compute_team_rating_counts_by_game|refresh_team_rating_counts_by_game_for_games|team_rating_counts_by_game)\\b"
files <- c(compute = sql_file("functions", "compute_team_rating_counts_by_game.sql"),
           refresh = sql_file("functions", "refresh_team_rating_counts_by_game_for_games.sql"),
           table = sql_file("materialized_views", "team_rating_counts_by_game.sql"),
           # CREATE OR REPLACE keeps the grants, so the file's DROP is left out.
           reader = sub("DROP FUNCTION IF EXISTS[^;]*;", "", sql_file("functions", "get_team_ratings_dynamic.sql")))
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
same <- function(a, b) q("SELECT (SELECT count(*) FROM (%s EXCEPT ALL %s) x) + (SELECT count(*) FROM (%s EXCEPT ALL %s) y) AS n", a, b, b, a)$n == 0

run("BEGIN"); run("SET LOCAL statement_timeout = '120s'")
temp <- gsub(paste0("basketball_test\\.", NEW), "pg_temp.\\1", files, perl = TRUE)
temp[["table"]] <- sub("DROP TABLE[^;]*;", "", temp[["table"]])
t0 <- Sys.time()
run(temp[["compute"]]); run(temp[["refresh"]]); run(temp[["table"]]); run(temp[["reader"]])
size <- q("SELECT count(*) n, pg_size_pretty(pg_table_size('pg_temp.team_rating_counts_by_game')) s FROM pg_temp.team_rating_counts_by_game")
cat(sprintf("table built in %.1fs: %d rows, %s\n", as.numeric(Sys.time() - t0, units = "secs"), as.integer(size$n), size$s))

cat("1. nightly refresh\n")
run("CREATE TEMP TABLE snap ON COMMIT DROP AS SELECT * FROM pg_temp.team_rating_counts_by_game")
q("SELECT pg_temp.refresh_team_rating_counts_by_game_for_games(ARRAY(SELECT game_id FROM basketball_test.etl_processed_games ORDER BY processed_at DESC, game_id DESC LIMIT 3))")
gate(same("SELECT * FROM snap", "SELECT * FROM pg_temp.team_rating_counts_by_game"), "refreshing the latest 3 games changes no row")
gate(q("SELECT pg_temp.refresh_team_rating_counts_by_game_for_games(ARRAY[]::int4[]) n")$n == 0, "an empty game list refreshes nothing")

cat("2. new reader against the live one, every column\n")
top <- q("SELECT team_id FROM basketball_test.team_ppp_ratings_mv WHERE game_year::int = 2027 ORDER BY rank_net_rtg LIMIT 3")$team_id
types <- q("SELECT game_type FROM basketball_test.final_schedule_mv WHERE game_year IN (2026, 2027) AND has_won IS NOT NULL GROUP BY 1 ORDER BY count(DISTINCT game_year) DESC, count(*) DESC")$game_type
# The page's rank arrows: the season up to the game day before the latest one.
prev_day <- function(gy) q("SELECT max(game_date)::date::text d FROM basketball_test.final_schedule_mv WHERE game_year = %d AND has_won IS NOT NULL AND game_date < (SELECT max(game_date) FROM basketball_test.final_schedule_mv WHERE game_year = %d AND has_won IS NOT NULL)", gy, gy)$d
FILTERS <- list(all = "", `rank arrows` = "p_end_date := '%s'", home = "p_home_away := 'home'", away = "p_home_away := 'away'", wins = "p_outcome := 'win'", losses = "p_outcome := 'loss'",
  last5 = "p_last_n_games := 5", last1 = "p_last_n_games := 1", `rounds 3-8` = "p_min_gn := 3, p_max_gn := 8",
  dates = "p_start_date := '%d-11-01', p_end_date := '%d-12-10'", `game type` = sprintf("p_game_type_csv := '%s'", types[1]), `two game types` = sprintf("p_game_type_csv := '%s'", paste(types[1:2], collapse = ",")), opponents = sprintf("p_opp_team_ids_csv := '%s'", paste(top, collapse = ",")),
  `top 4 opp` = "p_opp_rank_side := 'top', p_opp_rank_n := 4", `bottom 4 opp, defence` = "p_opp_rank_side := 'bottom', p_opp_rank_n := 4, p_opp_rank_metric := 'def'",
  `5 starters` = "p_num_starters_off := 5", `3-5 starters` = "p_num_starters_off_min := 3, p_num_starters_off_max := 5", `0-1 starters` = "p_num_starters_off_max := 1",
  `opp 0-2 starters` = "p_num_starters_def_max := 2", `both starters, away, last 8` = "p_num_starters_off_min := 4, p_num_starters_def_min := 4, p_home_away := 'away', p_last_n_games := 8",
  clutch = "p_max_margin := 5, p_max_time_remaining := 300", trailing = "p_margin_status := 'trailing'", `clutch starters` = "p_max_margin := 5, p_num_starters_off_min := 4")
fingerprint <- function(schema, gy, args) q("SELECT count(*)::int n, md5(string_agg(r::text, '|' ORDER BY r.team_id)) h FROM %s.get_team_ratings_dynamic(%d%s) r", schema, gy, if (nzchar(args)) paste0(", ", args) else "")
for (gy in c(2026L, 2027L)) {
  bad <- character(); rows <- 0L
  for (nm in names(FILTERS)) {
    args <- switch(nm, dates = sprintf(FILTERS[[nm]], gy - 1L, gy - 1L), `rank arrows` = sprintf(FILTERS[[nm]], prev_day(gy)), FILTERS[[nm]])
    old <- fingerprint("basketball_test", gy, args); new <- fingerprint("pg_temp", gy, args); rows <- rows + old$n
    if (!identical(old, new)) bad <- c(bad, nm)
    if (!old$n) cat("         no rows to compare:", gy, nm, "\n")
  }
  gate(!length(bad), sprintf("%d: %d filters, %d team rows identical%s", gy, length(FILTERS), rows, if (length(bad)) paste(" EXCEPT", paste(bad, collapse = ", ")) else ""))
  wide <- fingerprint("pg_temp", gy, "p_max_time_remaining := 1000000")
  gate(identical(wide, fingerprint("pg_temp", gy, "")), sprintf("%d: the action-row path over the whole game equals the stored path", gy))
}

cat("3. timings, warm, median of 5 (ms; page reads)\n")
run("CREATE FUNCTION pg_temp.ex(s text) RETURNS json LANGUAGE plpgsql AS $$ DECLARE j json; BEGIN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, FORMAT JSON) ' || s INTO j; RETURN j; END $$")
measure <- function(schema, gy, args) {
  r <- lapply(1:5, function(i) q("SELECT (j->0->>'Execution Time')::float8 ms, (j->0->'Plan'->>'Shared Hit Blocks')::int + (j->0->'Plan'->>'Shared Read Blocks')::int + (j->0->'Plan'->>'Local Hit Blocks')::int + (j->0->'Plan'->>'Local Read Blocks')::int pages FROM pg_temp.ex($q$SELECT * FROM %s.get_team_ratings_dynamic(%d%s)$q$) j", schema, gy, if (nzchar(args)) paste0(", ", args) else ""))
  c(stats::median(vapply(r, `[[`, 0, "ms")), r[[5]]$pages)
}
for (gy in c(2027L, 2026L)) for (nm in c("home", "last5", "3-5 starters", "clutch")) {
  a <- measure("basketball_test", gy, FILTERS[[nm]]); b <- measure("pg_temp", gy, FILTERS[[nm]])
  cat(sprintf("  %d %-13s %4.0f ms, %6d pages -> %4.0f ms, %6d pages\n", gy, nm, a[1], as.integer(a[2]), b[1], as.integer(b[2])))
}
run("ROLLBACK"); cat("rolled back; only temporary copies were written\n")
if (failed) { cat(failed, "gate(s) FAILED\n"); quit(status = 1) }
cat("every gate passed\n")

if (identical(Sys.getenv("CONFIRM_TEAM_RATING_COUNTS"), "1")) {
  run("BEGIN"); run("SET LOCAL lock_timeout = '5s'"); run("SET LOCAL statement_timeout = '120s'")
  acl <- function() q("SELECT proacl::text a FROM pg_proc WHERE oid = 'basketball_test.get_team_ratings_dynamic'::regproc")$a
  before <- acl()
  for (part in c("compute", "refresh", "table")) run(files[[part]])
  for (role in c("app_readonly", "service_role")) run(sprintf("GRANT SELECT ON basketball_test.team_rating_counts_by_game TO %s", role))
  run("ALTER TABLE basketball_test.team_rating_counts_by_game ENABLE ROW LEVEL SECURITY")
  run("CREATE POLICY app_readonly_select_all ON basketball_test.team_rating_counts_by_game FOR SELECT TO app_readonly USING (true)")
  run("REVOKE ALL ON basketball_test.team_rating_counts_by_game FROM PUBLIC, anon, authenticated")
  for (f in c("compute_team_rating_counts_by_game", "refresh_team_rating_counts_by_game_for_games")) run(sprintf("REVOKE ALL ON FUNCTION basketball_test.%s(int4[]) FROM PUBLIC, anon, authenticated, app_readonly", f))
  run(files[["reader"]])
  if (!identical(before, acl())) stop("the reader's grants changed; not committed")
  run("COMMIT"); cat("APPLIED. Now run the security audit: Rscript scripts/apply_db_security.R\n")
}
invisible(dbDisconnect(con))
