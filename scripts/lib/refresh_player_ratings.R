# refresh_player_ratings(con, leagues): re-rate every game (both leagues unless
# `leagues` names one) after a
# change to what a play is worth (a new win-probability fit, new play
# constants). Moved verbatim from scripts/fit_win_probability.R (2026-12-26);
# read that script's header for what it does and costs.
refresh_player_ratings <- function(con, leagues = c("il", "euro")) {
  stopifnot(length(leagues) > 0, leagues %in% c("il", "euro"))
  x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
  arr <- function(v) paste0("{", paste(v, collapse = ","), "}")
  secs <- function(t0) as.numeric(difftime(Sys.time(), t0, units = "secs"))
  in_txn <- function(...) {
    x("BEGIN"); x("SET LOCAL statement_timeout = '30min'"); x("SET LOCAL work_mem = '256MB'")
    tryCatch({ for (s in c(...)) x(s); x("COMMIT") }, error = function(e) { x("ROLLBACK"); stop(e) })
  }
  cat("\nRefreshing the player ratings for the new fit\n")
  if ("il" %in% leagues) {
  # Israeli: one season per transaction, in the ETL's Phase 4 order.
  for (y in dbGetQuery(con, "SELECT DISTINCT game_year FROM basketball_test.player_traditional_by_game ORDER BY 1")$game_year) {
    g <- dbGetQuery(con, "SELECT DISTINCT game_id FROM basketball_test.player_traditional_by_game WHERE game_year = $1 ORDER BY 1",
                    params = list(y))$game_id
    ga <- sprintf("'%s'::int4[]", arr(g)); t0 <- Sys.time()
    in_txn(sprintf("SELECT basketball_test.refresh_player_traditional_by_game_for_games(%s)", ga),
           sprintf("SELECT basketball_test.refresh_default_clutch_player_totals_for_games(%s)", ga),
           sprintf("SELECT basketball_test.refresh_player_stats_actions_for_games(%s)", ga),
           sprintf("SELECT basketball_test.refresh_player_traditional_stats_for_games(%s)", ga))
    cat(sprintf("  Israeli %d: %d games (%.0fs)\n", y, length(g), secs(t0)))
  }
  x("UPDATE basketball_test.app_meta SET value = to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
     updated_at = now() WHERE key = 'etl_full_last_success'")
  cat("  Israeli data version advanced\n")
  }
  if ("euro" %in% leagues) {
  # EuroLeague: the side table 20 games per transaction, then the tables that
  # read it and the season view together.
  g <- dbGetQuery(con, "SELECT DISTINCT game_id FROM euroleague.player_traditional_by_game ORDER BY 1")$game_id
  t0 <- Sys.time()
  for (b in split(g, ceiling(seq_along(g) / 20)))
    in_txn(sprintf("SELECT euroleague.refresh_player_rating_actions_for_games('%s'::bigint[])", arr(b)))
  cat(sprintf("  EuroLeague player_rating_actions: %d games (%.0fs)\n", length(g), secs(t0)))
  t0 <- Sys.time()
  in_txn("SELECT euroleague.refresh_default_clutch_player_for_games(NULL)",
         "SELECT euroleague.refresh_player_traditional_by_game_for_games(NULL)",
         "SELECT euroleague.refresh_app_materialized_views()")
  cat(sprintf("  EuroLeague tables and read views, as a load refreshes them (%.0fs); its data version moves with the next load\n", secs(t0)))
  }
  # Give back the space the rewrite left (one statement per table, outside a
  # transaction, as VACUUM requires).
  rewritten <- c("basketball_test.player_traditional_by_game", "basketball_test.default_clutch_player_totals_by_game",
                 "basketball_test.player_stats_actions_by_game", "basketball_test.player_traditional_stats_mv",
                 "euroleague.player_rating_actions", "euroleague.player_traditional_by_game",
                 "euroleague.default_clutch_player_totals_by_game")
  rewritten <- rewritten[startsWith(rewritten, "basketball_test.") & "il" %in% leagues |
                         startsWith(rewritten, "euroleague.") & "euro" %in% leagues]
  size <- function(tb) dbGetQuery(con, "SELECT pg_size_pretty(pg_total_relation_size($1::regclass)) AS s", params = list(tb))$s
  x("SET lock_timeout = '10s'")
  for (tb in rewritten) {
    before <- size(tb); t0 <- Sys.time()
    x(sprintf("VACUUM (FULL, ANALYZE) %s", tb))
    cat(sprintf("  %s: %s -> %s (%.0fs)\n", tb, before, size(tb), secs(t0)))
  }
  x("RESET lock_timeout")
}
