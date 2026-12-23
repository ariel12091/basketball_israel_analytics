# A play that scored nothing scored 0 points: store team_score as 0, never
# NULL, in basketball_test.df_pts_poss_lineups_longer_mv (the Israeli play
# table), as EuroLeague's play fact already does (points NOT NULL).
#
# Why: sum() over nothing but NULLs is NULL, so every bare sum(team_score)
# turned a group with possessions and no points into "unknown" points --
# 13,561 lineup-games and 92,360 player-game rows on 2026-12-23, and 15 On/Off
# players with no PPP who dropped out of the rank populations. About 110 other
# uses already read the NULL as 0 (COALESCE, na.rm); none reads it as "did not
# score" (that is parameters_made = 'made').
#
#   Rscript scripts/apply_team_score_zero.R [season]     (default 2027)
#
# Dry run by default, for ONE season, in one short REPEATABLE READ transaction
# that is rolled back, at the server's default work_mem. Every table and view
# the nightly ETL builds from the play table is refreshed for that season's
# games, first WITHOUT the change (so a table that was merely stale is not
# counted against it), then after that season's NULLs become 0, and the two
# are compared on that season's rows. Tables whose points are stored as a
# count must differ ONLY by NULL -> 0 in those columns (gated); tables with
# rates and ranks built from them are reported.
#
# One season at a time on purpose: on 2026-12-23 a single transaction running
# every refresh for every season twice, with work_mem 256MB, exhausted the
# 0.9 GB server and Postgres restarted. A full pass on every season (run once
# before that) showed every count table differing only by NULL -> 0.
#
# The play table is NOT rebuilt by refresh_df_pts_poss_lineups_longer_for_games:
# it reads the cold tables, which are empty between ETL runs, so a call would
# empty it. Its new definition is only installed.
#
# CONFIRM_TEAM_SCORE_ZERO=1 then applies, only if every gate passed:
#   1. one transaction: install the refresh function (grants checked), UPDATE
#      every NULL to 0, SET DEFAULT 0, SET NOT NULL;
#   2. VACUUM (FULL, ANALYZE) the play table (the UPDATE rewrites ~85% of rows);
#   3. the downstream refreshes season by season, one transaction per
#      refresh, with a pause between seasons.
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
args <- commandArgs(trailingOnly = TRUE)
season <- if (length(args)) as.integer(args[[1]]) else 2027L
stopifnot(!is.na(season), season >= 2020L, season <= 2040L)
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }
timed <- function(label, sql) {
  t0 <- Sys.time(); run(sql)
  cat(sprintf("       %-58s %6.1f s\n", label, as.numeric(difftime(Sys.time(), t0, units = "secs"))))
}

S <- "basketball_test"
PLAYS <- sprintf("%s.df_pts_poss_lineups_longer_mv", S)
FN_SIG <- sprintf("%s.refresh_df_pts_poss_lineups_longer_for_games(int4[])", S)
FN_FILE <- "sql/functions/refresh_df_pts_poss_lineups_longer_for_games.sql"
fn_sql <- gsub("\r", "", paste(readLines(FN_FILE, warn = FALSE, encoding = "UTF-8"), collapse = "\n"))
stopifnot(grepl("COALESCE(pws.team_score, 0) AS team_score", fn_sql, fixed = TRUE))
fn_acl <- function() q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", FN_SIG)

# Downstream, in the ETL's Phase 4 order; %1$s = schema, %2$s = the games.
# refresh_player_four_factors_by_game also refreshes player_onoff_totals_by_game.
REFRESHES <- c(
  "SELECT %1$s.refresh_mv_lineup_totals_by_day_for_games(%2$s)",
  "SELECT %1$s.refresh_lineup_four_factors_by_game_for_games(%2$s)",
  "SELECT %1$s.refresh_team_rating_counts_by_game_for_games(%2$s)",
  "REFRESH MATERIALIZED VIEW %1$s.team_ppp_ratings_mv",
  "SELECT %1$s.refresh_player_four_factors_by_game_for_games(%2$s)",
  "SELECT %1$s.refresh_team_metrics_by_game_for_games(%2$s)",
  "SELECT %1$s.refresh_player_traditional_by_game_for_games(%2$s)",
  "SELECT %1$s.refresh_default_clutch_player_totals_for_games(%2$s)",
  "SELECT %1$s.refresh_player_stats_actions_for_games(%2$s)",
  "SELECT %1$s.refresh_onoff_default_for_games(%2$s)",
  "SELECT %1$s.refresh_player_advanced_stats_for_games(%2$s)",
  "SELECT %1$s.refresh_player_traditional_stats_for_games(%2$s)",
  "REFRESH MATERIALIZED VIEW %1$s.team_four_factors_mv",
  "REFRESH MATERIALIZED VIEW %1$s.team_metrics_rolling_mv"
)
label_of <- function(r) sub("\\(.*$", "", sub("^(SELECT|REFRESH MATERIALIZED VIEW) %1\\$s\\.", "", r))
season_games <- function(gy) sprintf(
  "ARRAY(SELECT DISTINCT d.game_id FROM %s d JOIN %s.schedule s USING (game_id) WHERE s.game_year = %d ORDER BY 1)::int4[]",
  PLAYS, S, gy)
# (a view refresh takes no games: sprintf warns that %2$s is unused)
run_refreshes <- function(gy) for (r in REFRESHES) timed(label_of(r), suppressWarnings(sprintf(r, S, season_games(gy))))

# Stored counts: may differ only by NULL -> 0 in these columns.
COUNT_TABLES <- list(
  mv_lineup_totals_by_day = "total_pts",
  lineup_four_factors_by_game = "total_points",
  team_rating_counts_by_game = "pts",
  player_four_factors_by_game = "total_points",
  player_onoff_totals_by_game = "total_points",
  team_metrics_by_game_mv = "pts",
  player_traditional_by_game = "pts",
  default_clutch_player_totals_by_game = "pts",
  player_stats_actions_by_game = "points"
)
# Rates and ranks built from them: reported.
RATE_TABLES <- c("team_ppp_ratings_mv", "onoff_default_mv", "player_advanced_stats_mv",
                 "player_traditional_stats_mv", "team_four_factors_mv", "team_metrics_rolling_mv")
qi <- function(x) paste0('"', x, '"')
# pg_attribute, not information_schema: the latter omits materialized views.
cols_of <- function(t) q("SELECT attname c FROM pg_attribute WHERE attrelid = '%s.%s'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", S, t)$c
# The season's rows of a table, by the first season column it has.
season_where <- function(t, gy) {
  cs <- cols_of(t)
  if ("game_year" %in% cs) return(sprintf("game_year = %d", gy))
  if ("Year" %in% cs) return(sprintf('"Year" = %d', gy))
  if ("game_id" %in% cs) return(sprintf("game_id = ANY(%s)", season_games(gy)))
  stop("no season column in ", t)
}

cat(sprintf("       season %d (%s games)\n", season,
            q("SELECT cardinality(%s) n", season_games(season))$n))
run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '300s'")
run("SET LOCAL idle_in_transaction_session_timeout = '120s'")

before <- q("SELECT count(*) n, count(*) FILTER (WHERE team_score IS NULL) nulls, sum(team_score) pts FROM %s WHERE game_id = ANY(%s)", PLAYS, season_games(season))
cat(sprintf("       play rows %s, NULL team_score %s, points %s\n", before$n, before$nulls, before$pts))

cat("       baseline, without the change:\n")
run_refreshes(season)
where <- setNames(lapply(c(names(COUNT_TABLES), RATE_TABLES), season_where, gy = season), c(names(COUNT_TABLES), RATE_TABLES))
onoff_sql <- sprintf('SELECT count(*) n FROM %s.onoff_default_mv WHERE %s AND ("Off ON PPP" IS NULL OR "Def ON PPP" IS NULL OR "Off OFF PPP" IS NULL OR "Def OFF PPP" IS NULL) AND "ON Poss" > 0 AND "OFF Poss" > 0', S, where$onoff_default_mv)
onoff0 <- q("%s", onoff_sql)$n
for (t in names(where)) run(sprintf("CREATE TEMP TABLE snap_%s AS SELECT * FROM %s.%s WHERE %s", t, S, t, where[[t]]))

cat("       with the change:\n")
acl0 <- fn_acl()
timed("install refresh_df_pts_poss_lineups_longer_for_games", fn_sql)
gate(identical(acl0, fn_acl()), "refresh function: grants and settings unchanged")
timed("UPDATE team_score NULL -> 0 (this season)",
      sprintf("UPDATE %s SET team_score = 0 WHERE team_score IS NULL AND game_id = ANY(%s)", PLAYS, season_games(season)))
after <- q("SELECT count(*) n, count(*) FILTER (WHERE team_score IS NULL) nulls, sum(team_score) pts FROM %s WHERE game_id = ANY(%s)", PLAYS, season_games(season))
gate(after$n == before$n && after$nulls == 0 && after$pts == before$pts,
     sprintf("play table: same %s rows and %s points, no NULL", after$n, after$pts))
run_refreshes(season)

cat("\n       stored counts (may differ only by NULL -> 0 points):\n")
for (t in names(COUNT_TABLES)) {
  cs <- cols_of(t); p <- COUNT_TABLES[[t]]
  stopifnot(p %in% cs)
  # Points read as NULL -> 0 on both sides: a NULL that stays NULL (games with
  # no play-by-play, e.g. the 2025 State Cup) is unknown, not a difference.
  sel <- paste(ifelse(cs == p, sprintf("COALESCE(%s, 0) AS %s", qi(cs), qi(cs)), qi(cs)), collapse = ", ")
  cur <- sprintf("SELECT * FROM %s.%s WHERE %s", S, t, where[[t]])
  cur_sel <- sprintf("SELECT %s FROM %s.%s WHERE %s", sel, S, t, where[[t]])
  raw1 <- q("SELECT count(*) n FROM (SELECT * FROM snap_%s EXCEPT ALL %s) x", t, cur)$n
  e1 <- q("SELECT count(*) n FROM (SELECT %s FROM snap_%s EXCEPT ALL %s) x", sel, t, cur_sel)$n
  e2 <- q("SELECT count(*) n FROM (%s EXCEPT ALL SELECT %s FROM snap_%s) x", cur_sel, sel, t)$n
  nn <- q("SELECT (SELECT count(*) FROM snap_%s) o, (SELECT count(*) FROM %s.%s WHERE %s) n, (SELECT count(*) FROM snap_%s WHERE %s IS NULL) onull, (SELECT count(*) FROM %s.%s WHERE %s AND %s IS NULL) nnull",
          t, S, t, where[[t]], t, qi(p), S, t, where[[t]], qi(p))
  gate(nn$o == nn$n && e1 == 0 && e2 == 0,
       sprintf("%-38s %7s rows, %6s changed, NULL %s: %s -> %s, other differences %s/%s",
               t, nn$n, raw1, p, nn$onull, nn$nnull, e1, e2))
}
cat("\n       rates and ranks (reported):\n")
for (t in RATE_TABLES) {
  d <- q("SELECT (SELECT count(*) FROM snap_%s) o, (SELECT count(*) FROM %s.%s WHERE %s) n, (SELECT count(*) FROM (SELECT * FROM snap_%s EXCEPT ALL SELECT * FROM %s.%s WHERE %s) x) old_only",
         t, S, t, where[[t]], t, S, t, where[[t]])
  gate(d$o == d$n, sprintf("%-38s %7s rows, %6s changed", t, d$n, d$old_only))
}
# Left after the change: a side with no possessions at all (one ON possession,
# on the other side), where PPP is 0/0 -- 3 players over all seasons on 2026-12-23.
cat(sprintf("       On/Off players with possessions but a NULL PPP: %s -> %s\n", onoff0, q("%s", onoff_sql)$n))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_TEAM_SCORE_ZERO"), "1")) quit(status = 0L)

run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(fn_sql)
if (!identical(acl0, fn_acl())) { run("ROLLBACK"); stop("grants or settings changed - rolled back") }
run(sprintf("UPDATE %s SET team_score = 0 WHERE team_score IS NULL", PLAYS))
run(sprintf("ALTER TABLE %s ALTER COLUMN team_score SET DEFAULT 0, ALTER COLUMN team_score SET NOT NULL", PLAYS))
run("COMMIT")
cat("APPLIED: play table team_score 0, NOT NULL\n")
run("SET lock_timeout = '10s'")
timed("VACUUM (FULL, ANALYZE) play table", sprintf("VACUUM (FULL, ANALYZE) %s", PLAYS))
run("RESET lock_timeout"); run("SET statement_timeout = '300s'")
seasons <- q("SELECT DISTINCT s.game_year FROM %s.schedule s WHERE s.game_id IN (SELECT DISTINCT game_id FROM %s) ORDER BY 1 DESC", S, PLAYS)$game_year
for (gy in seasons) {
  cat(sprintf("       season %d:\n", gy))
  run_refreshes(gy)
  Sys.sleep(15)
}
cat("APPLIED: downstream tables refreshed, season by season\n")
