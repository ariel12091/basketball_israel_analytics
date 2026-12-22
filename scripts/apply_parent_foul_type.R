# Store each play's parent foul type once (parent_foul_type on
# basketball_test.df_pts_poss_lineups_longer_mv, filled by
# refresh_ft_credit_fields_for_games) and have the eleven readers that looked the
# parent up again read it instead. Files: sql/functions/*.sql (see CHANGED) and
# sql/materialized_views/df_pts_poss_longer.sql.
#
#   Rscript scripts/apply_parent_foul_type.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back and
# never writes a live table: the per-play table is copied into pg_temp with the
# new column, the new functions are created in pg_temp against that copy (the two
# refresh functions write to pg_temp copies of their tables), and every reader is
# compared with the live one under several filters. Temp space: about 0.3 GB.
# Run the Supabase Overview workflow first; not while a load is running.
#
# CONFIRM_PARENT_FOUL_TYPE=1 then applies, only if every gate passed: the column
# is added in its own short transaction, then the fill and the new functions are
# committed together (the readers never see an empty column), grants unchanged.
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

S <- "basketball_test"; T <- "basketball_test.df_pts_poss_lineups_longer_mv"
CHANGED <- c("refresh_ft_credit_fields_for_games", "compute_lineup_four_factors_by_game", "compute_player_traditional_by_game",
  "compute_player_traditional_stats", "fetch_lineups_four_factors", "get_player_traditional_dynamic",
  "refresh_player_advanced_stats_for_games", "refresh_player_four_factors_by_game_for_games",
  "get_team_four_factors_dashboard_dynamic", "get_team_four_factors_dynamic", "compute_player_stats_actions_by_game",
  "get_team_traditional_dynamic")
read_sql <- function(p) gsub("\r", "", paste(readLines(p, warn = FALSE, encoding = "UTF-8"), collapse = "\n"))
# Only CREATE OR REPLACE of the changed functions runs (the files also hold DROPs
# and an unchanged wrapper; a DROP would lose grants). Signatures are unchanged.
functions <- unlist(lapply(CHANGED, function(n) {
  t <- read_sql(sprintf("sql/functions/%s.sql", n))
  m <- regmatches(t, gregexpr("(?s)CREATE OR REPLACE FUNCTION basketball_test\\.(\\w+)\\(.*?AS (\\$\\w*\\$).*?\\2;", t, perl = TRUE))[[1]]
  m[startsWith(m, sprintf("CREATE OR REPLACE FUNCTION basketball_test.%s(", n))]
}))
stopifnot(length(functions) == length(CHANGED) + 1L)  # compute_player_traditional_by_game has two overloads
in_temp <- function(s) {
  for (n in CHANGED) s <- gsub(sprintf("basketball_test.%s(", n), sprintf("pg_temp.%s(", n), s, fixed = TRUE)
  s <- gsub("basketball_test.df_pts_poss_lineups_longer_mv", "pg_temp.dfppl", s, fixed = TRUE)
  s <- gsub("basketball_test\\.player_advanced_stats_mv\\b", "pg_temp.pasm", s, perl = TRUE)
  s <- gsub("basketball_test\\.player_four_factors_by_game\\b", "pg_temp.pffg", s, perl = TRUE)
  sub("PERFORM basketball_test.refresh_player_onoff_totals_by_game_for_games(game_ids);", "", s, fixed = TRUE)
}
finger <- function(sql) q("SELECT count(*)::int n, md5(string_agg(r::text, '|' ORDER BY r::text)) h FROM (%s) r", sql)
same <- function(label, old, new) { a <- finger(old); b <- finger(new)
  gate(identical(a, b) && a$n > 0, sprintf("%-62s %6d rows%s", label, a$n, if (identical(a, b)) "" else sprintf(" DIFFER (new %d)", b$n))) }
diff <- function(a, b) q("SELECT (SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) x) + (SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) y) n", a, b, b, a)$n

run("BEGIN ISOLATION LEVEL REPEATABLE READ"); run("SET LOCAL statement_timeout = '600s'")
t0 <- Sys.time()
run(sprintf("CREATE TEMP TABLE dfppl AS SELECT d.*, NULL::text AS parent_foul_type FROM %s d", T))
for (ix in q("SELECT indexdef FROM pg_indexes WHERE schemaname = '%s' AND tablename = 'df_pts_poss_lineups_longer_mv'", S)$indexdef)
  run(sub("ON basketball_test.df_pts_poss_lineups_longer_mv", "ON pg_temp.dfppl", sub("INDEX (\\w+)", "INDEX t_\\1", ix), fixed = TRUE))
run("ANALYZE pg_temp.dfppl")
for (f in functions) run(in_temp(f))
cat(sprintf("copied the per-play table and created %d functions in %.0f s\n", length(functions), as.numeric(difftime(Sys.time(), t0, units = "secs"))))

# 1. The fill: only parent_foul_type changes, and it equals a direct lookup.
expect <- q("SELECT count(*) n FROM %s d JOIN (SELECT DISTINCT game_id, id FROM %s WHERE type = 'foul') f ON f.game_id = d.game_id AND f.id = d.parent_action_id", T, T)$n
n <- q("SELECT pg_temp.refresh_ft_credit_fields_for_games(NULL::int4[]) n")$n; run("ANALYZE pg_temp.dfppl")
gate(n == expect && q("SELECT count(*) n FROM pg_temp.dfppl WHERE parent_foul_type IS NOT NULL")$n == expect,
  sprintf("the fill sets parent_foul_type on exactly the %d rows whose parent is a foul", as.integer(expect)))
gate(q("SELECT count(*) n FROM pg_temp.dfppl t JOIN %s l USING (game_id, id, team_id) WHERE t.type_lineup IS NOT DISTINCT FROM l.type_lineup AND t.parent_foul_type IS NOT NULL AND (t.credit_lineup_hash, t.credit_segment_id, t.credit_num_starters, t.credit_own_starters, t.credit_opp_starters) IS DISTINCT FROM (l.credit_lineup_hash, l.credit_segment_id, l.credit_num_starters, l.credit_own_starters, l.credit_opp_starters)", T)$n == 0,
  "and leaves the credit columns as stored")
gate(q("SELECT count(*) n FROM pg_temp.dfppl d WHERE d.parent_foul_type IS DISTINCT FROM (SELECT min(f.parameters_type) FROM %s f WHERE f.game_id = d.game_id AND f.id = d.parent_action_id AND f.type = 'foul') AND d.type = 'freeThrow'", T)$n == 0,
  "every free throw's parent_foul_type equals its parent foul's type")
g2 <- q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE game_year = 2027 AND team_score IS NOT NULL GROUP BY game_id ORDER BY max(game_date) DESC, game_id DESC LIMIT 2")$game_id
ids2 <- sprintf("ARRAY[%s]::int4[]", paste(g2, collapse = ","))
before <- finger(sprintf("SELECT game_id, id, team_id, type_lineup, parent_foul_type FROM pg_temp.dfppl WHERE game_id = ANY(%s)", ids2))
run(sprintf("UPDATE pg_temp.dfppl SET parent_foul_type = NULL WHERE game_id = ANY(%s)", ids2)); q("SELECT pg_temp.refresh_ft_credit_fields_for_games(%s)", ids2)
gate(identical(before, finger(sprintf("SELECT game_id, id, team_id, type_lineup, parent_foul_type FROM pg_temp.dfppl WHERE game_id = ANY(%s)", ids2))),
  sprintf("a load's fill of games %s gives the same values", paste(g2, collapse = ", ")))

# 2. Every reader: the live function on the live table vs the new one on the copy.
F <- c(all = "", home = "p_home_away := 'home'", last5 = "p_last_n_games := 5",
  clutch = "p_max_margin := 5, p_max_time_remaining := 300", `clutch, trailing` = "p_margin_status := 'trailing', p_max_time_remaining := 300")
STARTERS <- c(`clutch, 3+ starters` = "p_max_margin := 5, p_max_time_remaining := 300, p_num_starters_off_min := 3", `4+ starters` = "p_num_starters_off_min := 4")
call <- function(sch, fn, args) sprintf("SELECT * FROM %s.%s(%s)", sch, fn, args)
# The live get_player_traditional_dynamic looks each parent up through a CTE the
# planner estimates at one row; for 2026-27 that plan ran over 7 minutes (seen
# 2026-12-22). Its answer is read with nested loops off, for this check only.
OLD_NL_OFF <- "get_player_traditional_dynamic"
both <- function(label, fn, args) {
  nl <- fn %in% OLD_NL_OFF
  if (nl) q("SELECT set_config('enable_nestloop', 'off', true)")
  t0 <- Sys.time(); a <- finger(call(S, fn, args)); t1 <- Sys.time()
  if (nl) q("SELECT set_config('enable_nestloop', 'on', true)")
  b <- finger(call("pg_temp", fn, args)); t2 <- Sys.time()
  gate(identical(a, b) && a$n > 0, sprintf("%-62s %6d rows%s  (%.1f -> %.1f s)", label, a$n, if (identical(a, b)) "" else sprintf(" DIFFER (new %d)", b$n),
    as.numeric(difftime(t1, t0, units = "secs")), as.numeric(difftime(t2, t1, units = "secs"))))
}
arg <- function(...) paste(Filter(nzchar, c(...)), collapse = ", ")
for (gy in c(2026L, 2027L)) {
  for (nm in names(c(F, STARTERS))) {
    f <- c(F, STARTERS)[[nm]]
    for (size in c(5L, 2L)) both(sprintf("%d lineups FF size %d, %s", gy, size, nm), "fetch_lineups_four_factors", arg(sprintf("p_num_lineup := %d::int2, p_min_poss := 0, p_game_year := %d", size, gy), f))
    both(sprintf("%d team FF, %s", gy, nm), "get_team_four_factors_dynamic", arg(sprintf("p_game_year := %d", gy), f))
    both(sprintf("%d team FF dashboard, %s", gy, nm), "get_team_four_factors_dashboard_dynamic", arg(sprintf("p_game_year := %d", gy), f))
  }
  for (nm in names(F)) {
    for (side in c("offense", "defense")) for (tot in c("TRUE", "FALSE"))
      both(sprintf("%d team traditional %s%s, %s", gy, side, if (tot == "FALSE") " (action path)" else "", nm), "get_team_traditional_dynamic",
        arg(sprintf("p_game_year := %d, p_side := '%s', p_use_game_totals := %s", gy, side, tot), F[[nm]]))
    both(sprintf("%d player traditional, %s", gy, nm), "get_player_traditional_dynamic", arg(sprintf("p_game_year := %d", gy), F[[nm]]))
  }
  ids <- sprintf("ARRAY(SELECT game_id FROM basketball_test.final_schedule_mv WHERE game_year = %d AND team_score IS NOT NULL GROUP BY game_id ORDER BY max(game_date) DESC, game_id DESC LIMIT 20)::int4[]", gy)
  both(sprintf("%d compute_lineup_four_factors_by_game, 20 games", gy), "compute_lineup_four_factors_by_game", ids)
  both(sprintf("%d compute_player_traditional_by_game, 20 games", gy), "compute_player_traditional_by_game", ids)
  both(sprintf("%d compute_player_traditional_by_game clutch, 20 games", gy), "compute_player_traditional_by_game", paste0(ids, ", TRUE"))
  both(sprintf("%d compute_player_stats_actions_by_game, 20 games", gy), "compute_player_stats_actions_by_game", ids)
  both(sprintf("%d compute_player_traditional_stats, season", gy), "compute_player_traditional_stats", sprintf("ARRAY[%d]", gy))
}

# 3. The two refresh functions a load calls, writing to pg_temp copies.
run("CREATE TEMP TABLE pasm AS SELECT * FROM basketball_test.player_advanced_stats_mv")
run(sprintf("CREATE TEMP TABLE pffg AS SELECT * FROM basketball_test.player_four_factors_by_game WHERE game_id = ANY(%s)", ids2))
q("SELECT pg_temp.refresh_player_advanced_stats_for_games(%s)", ids2)
q("SELECT pg_temp.refresh_player_four_factors_by_game_for_games(%s)", ids2)
img <- function(tbl, w = "") sprintf("SELECT to_jsonb(t) - 'derived_at' - 'refreshed_at' r FROM %s t %s", tbl, w)
gate(diff(img("pg_temp.pasm"), img("basketball_test.player_advanced_stats_mv")) == 0, "refresh_player_advanced_stats_for_games rewrites the season row-for-row")
gate(diff(img("pg_temp.pffg"), img("basketball_test.player_four_factors_by_game", sprintf("WHERE game_id = ANY(%s)", ids2))) == 0,
  sprintf("refresh_player_four_factors_by_game_for_games rewrites games %s row-for-row", paste(g2, collapse = ", ")))

# 4. Time: the filtered readers that looked the parent up per call.
run("CREATE FUNCTION pg_temp.ex(s text) RETURNS json LANGUAGE plpgsql AS $$ DECLARE j json; BEGIN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ' || s INTO j; RETURN j; END $$")
ms <- function(sql) stats::median(vapply(1:3, function(i) q("SELECT (pg_temp.ex($q$%s$q$)->0->>'Execution Time')::float8 ms", sql)$ms, 0))
for (x in list(c("fetch_lineups_four_factors", "p_num_lineup := 5::int2, p_min_poss := 0, p_game_year := 2026, p_max_margin := 5, p_max_time_remaining := 300"),
               c("get_team_four_factors_dynamic", "p_game_year := 2026, p_max_margin := 5, p_max_time_remaining := 300"),
               c("get_team_four_factors_dashboard_dynamic", "p_game_year := 2026, p_max_margin := 5, p_max_time_remaining := 300"),
               c("get_player_traditional_dynamic", "p_game_year := 2026, p_max_margin := 5, p_max_time_remaining := 300")))
  cat(sprintf("       %-40s 2026 clutch %6.0f -> %5.0f ms\n", x[1], ms(call(S, x[1], x[2])), ms(call("pg_temp", x[1], x[2]))))
run("ROLLBACK"); cat(if (failed) paste(failed, "gate(s) FAILED") else "every gate passed", "- rolled back\n")
if (failed) quit(status = 1)
if (!identical(Sys.getenv("CONFIRM_PARENT_FOUL_TYPE"), "1")) quit(status = 0)

acl <- function() q("SELECT p.oid::regprocedure::text f, p.proacl::text a, p.proconfig::text c FROM pg_proc p WHERE p.pronamespace = '%s'::regnamespace AND p.proname IN (%s) ORDER BY 1", S, paste0("'", CHANGED, "'", collapse = ","))
before <- acl()
run("BEGIN"); run("SET LOCAL lock_timeout = '5s'")
if (!"parent_foul_type" %in% q("SELECT column_name FROM information_schema.columns WHERE table_schema = '%s' AND table_name = 'df_pts_poss_lineups_longer_mv'", S)$column_name)
  run(sprintf("ALTER TABLE %s ADD COLUMN parent_foul_type text", T))
run("COMMIT")
run("BEGIN"); run("SET LOCAL lock_timeout = '5s'"); run("SET LOCAL statement_timeout = '300s'")
for (f in functions) run(f)  # readers and fill in one transaction: no reader sees an empty column
q("SELECT basketball_test.refresh_ft_credit_fields_for_games(NULL::int4[]) n")
set_now <- q("SELECT count(*) n FROM %s WHERE parent_foul_type IS NOT NULL", T)$n
if (set_now != expect || !identical(before, acl())) { run("ROLLBACK"); stop("not committed: ", set_now, " rows set (expected ", expect, "), or grants changed") }
run("COMMIT"); run(sprintf("ANALYZE %s", T))
cat(sprintf("APPLIED: parent_foul_type set on %d rows, %d functions replaced, grants unchanged\n", as.integer(set_now), length(functions)))
