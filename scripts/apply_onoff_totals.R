# Store each player's On/Off counts per game once, without the starters split
# (player_onoff_totals_by_game), and have the filtered On/Off readers sum that
# unless a starters filter is set. Israel: sql/functions + sql/materialized_views;
# EuroLeague: euroleague/sql/071_onoff_totals_by_game.sql.
#
#   Rscript scripts/apply_onoff_totals.R il | E | U
#
# Dry run by default: the repo's own files run with every new object in pg_temp,
# are compared with the live readers, and are rolled back. (E and U are the same
# change checked on each competition.) CONFIRM_ONOFF_TOTALS=1 then applies, only
# if every gate passed: once with il, once with E. Not while a load is running.
# Merge the EuroLeague loader's list of known tables first.
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
comp <- match.arg(commandArgs(TRUE)[1], c("il", "E", "U")); euro <- comp != "il"
schema <- if (euro) "euroleague" else "basketball_test"
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(comp, if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

read_sql <- function(p) gsub("\r", "", paste(readLines(p, warn = FALSE, encoding = "UTF-8"), collapse = "\n"))
files <- if (euro) "euroleague/sql/071_onoff_totals_by_game.sql" else c("sql/materialized_views/player_onoff_totals_by_game.sql",
  sprintf("sql/functions/%s.sql", c("refresh_player_onoff_totals_by_game_for_games", "refresh_player_four_factors_by_game_for_games", "onoff_compute", "four_factors_dashboard_compute")))
text <- paste(vapply(files, read_sql, ""), collapse = "\n")
pick <- function(rx) regmatches(text, gregexpr(rx, text, perl = TRUE))[[1]]
# Only these two kinds of statement run: a DROP would lose grants or data.
table_sql <- pick("(?s)CREATE TABLE (?:IF NOT EXISTS )?.*?\\n\\);")
functions <- pick("(?s)CREATE OR REPLACE FUNCTION .*?AS (\\$\\w*\\$).*?\\1;")
stopifnot(length(table_sql) == 1L, length(functions) == 4L)
in_temp <- function(s) gsub(sprintf("\\b%s\\.(player_onoff_totals_by_game|refresh_player_onoff_totals_by_game_for_games)\\b", schema), "pg_temp.\\1",
  sub(sprintf("FUNCTION %s.", schema), "FUNCTION pg_temp.", s, fixed = TRUE), perl = TRUE)
arr <- if (euro) "bigint[]" else "int4[]"
READERS <- c("onoff_compute", "four_factors_dashboard_compute")

run("BEGIN"); run("SET LOCAL statement_timeout = '110s'")
run(sub("CREATE TABLE (IF NOT EXISTS )?pg_temp\\.", "CREATE TEMP TABLE ", in_temp(table_sql)))
for (f in functions) run(in_temp(f))
t0 <- Sys.time(); n <- q("SELECT pg_temp.refresh_player_onoff_totals_by_game_for_games(NULL::%s) n", arr)$n; run("ANALYZE pg_temp.player_onoff_totals_by_game")
cat(sprintf("%s totals: %d rows, %s, filled in %.0fs\n", schema, as.integer(n), q("SELECT pg_size_pretty(pg_total_relation_size('pg_temp.player_onoff_totals_by_game')) s")$s, as.numeric(Sys.time() - t0, units = "secs")))

seasons <- if (euro) c(2025L, 2026L) else c(2026L, 2027L)
base <- function(fn, gy) if (euro) sprintf("p_competition := '%s', p_game_year := %d", comp, gy) else if (fn == "onoff_compute")
  sprintf("p_start_date := '%d-09-01', p_end_date := '%d-07-01', p_team_ids := NULL, p_min_all := 0, p_min_on := 0, p_min_net := -1000000000, p_game_year := '%d'", gy - 1L, gy, gy) else sprintf("p_game_year := %d", gy)
team_arg <- function(fn) if (!euro && fn == "onoff_compute") "p_team_ids" else "p_team_ids_csv"
FILTERS <- c(all = "", home = "p_home_away := 'home'", away = "p_home_away := 'away'", wins = "p_outcome := 'win'", losses = "p_outcome := 'loss'",
  last5 = "p_last_n_games := 5", rounds = "p_min_gn := 3, p_max_gn := 8", top4 = "p_opp_rank_side := 'top', p_opp_rank_n := 4, p_opp_rank_metric := 'net'",
  bottom4 = "p_opp_rank_side := 'bottom', p_opp_rank_n := 4, p_opp_rank_metric := 'def'", starters = "p_num_starters_off_min := 3",
  `opp starters, home` = "p_num_starters_def_max := 2, p_home_away := 'home'", `top4, starters` = "p_opp_rank_side := 'top', p_opp_rank_n := 4, p_opp_rank_metric := 'off', p_num_starters_off_min := 4",
  team = "TEAM", `every starters` = "p_num_starters_off_min := 0")
call <- function(sch, fn, gy, f) { a <- base(fn, gy)
  if (identical(f, "TEAM")) { if (fn == "onoff_compute" && !euro) a <- sub("p_team_ids := NULL, ", "", a, fixed = TRUE)
    f <- sprintf("%s := (SELECT min(team_id)::text FROM %s.player_four_factors_by_game WHERE game_year = %d%s)", team_arg(fn), schema, gy,
      if (euro) sprintf(" AND game_id IN (SELECT game_id FROM euroleague.schedule WHERE competition = '%s')", comp) else "") }
  sprintf("SELECT * FROM %s.%s(%s%s)", sch, fn, a, if (nzchar(f)) paste0(", ", f) else "") }
finger <- function(sql) q("SELECT count(*)::int n, md5(string_agg(r::text, '|' ORDER BY r::text)) h FROM (%s) r", sql)
for (fn in READERS) for (gy in seasons) {
  bad <- character(); rows <- 0L; whole <- NULL
  for (nm in names(FILTERS)) {
    a <- finger(call(schema, fn, gy, FILTERS[[nm]])); b <- finger(call("pg_temp", fn, gy, FILTERS[[nm]])); rows <- rows + a$n
    if (!identical(a, b) || !a$n) bad <- c(bad, nm)
    if (nm == "all") whole <- b
    if (nm == "every starters" && !identical(whole, b)) bad <- c(bad, "totals differ from the starters split")
  }
  gate(!length(bad), sprintf("%d %s: %d filters, %d player rows identical%s", gy, fn, length(FILTERS), rows, if (length(bad)) paste(" EXCEPT", paste(bad, collapse = ", ")) else ""))
}
run("CREATE FUNCTION pg_temp.ex(s text) RETURNS json LANGUAGE plpgsql AS $$ DECLARE j json; BEGIN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ' || s INTO j; RETURN j; END $$")
ms <- function(sql) stats::median(vapply(1:3, function(i) q("SELECT (pg_temp.ex($q$%s$q$)->0->>'Execution Time')::float8 ms", sql)$ms, 0))
for (fn in READERS) for (nm in c("home", "starters")) cat(sprintf("%s %-31s %-9s %5.0f -> %4.0f ms\n", comp, fn, nm,
  ms(call(schema, fn, max(seasons), FILTERS[[nm]])), ms(call("pg_temp", fn, max(seasons), FILTERS[[nm]]))))

# The refresh a load calls, on the two latest games: it rewrites both tables with
# the same rows. Last, because it holds those games' row locks until ROLLBACK.
if (comp != "U") {
  ids <- sprintf("ARRAY[%s]::%s", paste(format(q("SELECT DISTINCT game_id FROM %s.player_four_factors_by_game WHERE game_year = %d ORDER BY 1 DESC LIMIT 2", schema, max(seasons))$game_id, scientific = FALSE, trim = TRUE), collapse = ","), arr)
  src <- sprintf("SELECT to_jsonb(p)%s r FROM %s.player_four_factors_by_game p WHERE game_id = ANY(%s)", if (euro) " - 'derived_at' - 'load_run_id'" else "", schema, ids)
  run(paste("CREATE TEMP TABLE src0 AS", src)); run(paste0("CREATE TEMP TABLE tot0 AS SELECT * FROM pg_temp.player_onoff_totals_by_game"))
  touched <- q("SELECT pg_temp.refresh_player_four_factors_by_game_for_games(%s) n", ids)$n
  diff <- function(a, b) q("SELECT (SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) x) + (SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) y) n", a, b, b, a)$n
  gate(touched > 0 && diff(src, "SELECT * FROM src0") == 0, sprintf("a load's refresh of 2 games rewrites the same %d detailed rows", as.integer(touched)))
  gate(diff("SELECT * FROM pg_temp.player_onoff_totals_by_game", "SELECT * FROM tot0") == 0, "and the totals stay equal")
}
run("ROLLBACK"); cat(comp, if (failed) paste(failed, "gate(s) FAILED") else "every gate passed", "- rolled back\n")
if (failed) quit(status = 1)
if (!identical(Sys.getenv("CONFIRM_ONOFF_TOTALS"), "1")) quit(status = 0)

stopifnot(comp != "U")
acl <- function() q("SELECT proname, proacl::text a FROM pg_proc WHERE pronamespace = '%s'::regnamespace AND proname IN ('onoff_compute','four_factors_dashboard_compute','refresh_player_four_factors_by_game_for_games') ORDER BY 1", schema)
run("BEGIN"); run("SET LOCAL lock_timeout = '5s'"); run("SET LOCAL statement_timeout = '110s'")
before <- acl(); tbl <- paste0(schema, ".player_onoff_totals_by_game"); roles <- if (euro) "app_readonly" else "app_readonly, service_role"
run(table_sql)
run(sprintf("REVOKE ALL ON %s FROM PUBLIC, anon, authenticated", tbl)); run(sprintf("GRANT SELECT ON %s TO %s", tbl, roles))
run(sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY", tbl))
run(sprintf("CREATE POLICY app_readonly_select_all ON %s FOR SELECT TO app_readonly USING (true)", tbl))
for (f in functions) run(f)
run(sprintf("REVOKE ALL ON FUNCTION %s.refresh_player_onoff_totals_by_game_for_games(%s) FROM PUBLIC, anon, authenticated, app_readonly", schema, arr))
n <- q("SELECT %s.refresh_player_onoff_totals_by_game_for_games(NULL::%s) n", schema, arr)$n; run(paste("ANALYZE", tbl))
wrong <- q("SELECT count(*) n FROM (SELECT game_id, team_id, player_id, is_on_key, coalesce(type_lineup, '') t, sum(total_points) p, sum(total_poss) o, sum(onoff_minutes) m FROM %s.player_four_factors_by_game GROUP BY 1,2,3,4,5) a FULL JOIN (SELECT *, coalesce(type_lineup, '') t FROM %s) b USING (game_id, team_id, player_id, is_on_key, t) WHERE (a.p, a.o, a.m) IS DISTINCT FROM (b.total_points, b.total_poss, b.onoff_minutes)", schema, tbl)$n
if (wrong || !identical(before, acl())) { run("ROLLBACK"); stop("not committed: ", wrong, " wrong rows, or grants changed") }
run("COMMIT"); cat(sprintf("%s APPLIED: %d rows, grants unchanged\n", schema, as.integer(n)))
