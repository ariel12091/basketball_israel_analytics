# Apply two fixes behind the failing nightly R tests (2026-12-14):
#   1. players are paired with lineups within a season only: the three On/Off
#      refresh functions, then the rows they left behind;
#   2. win_prob_states(): a possession belongs to the period it ends in.
#
# Dry run by default: one transaction, every gate, then ROLLBACK. Set
# CONFIRM_NIGHTLY_FIXES=1 to COMMIT (which also advances
# app_meta.etl_full_last_success, the cache version). No function is dropped,
# so grants stay.
#
# Gates for 1: only games holding a row the season match removes are refreshed;
# no ON row, and no row of a player on that season's roster outside
# EXPECTED_PLAYERS, changes; the season tables keep their players.
confirm <- identical(Sys.getenv("CONFIRM_NIGHTLY_FIXES", "0"), "1")
EXPECTED_PLAYERS <- c(1640L, 2035L)
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql) dbGetQuery(con, sql, immediate = TRUE)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
run_file <- function(f) x(paste(readLines(f, encoding = "UTF-8", warn = FALSE), collapse = "\n"))
took <- function(label, expr) { t0 <- Sys.time(); v <- force(expr); cat(sprintf("%s: %.1fs\n", label, as.numeric(difftime(Sys.time(), t0, units = "secs")))); v }
# Rows of a and b that differ, matched on keys; a NULL equals a NULL.
changed <- function(a, b, keys) {
  id <- function(d) do.call(paste, d[keys])
  both <- intersect(id(a), id(b)); u <- a[match(both, id(a)), ]; v <- b[match(both, id(b)), ]
  cols <- setdiff(names(a), keys)
  diff <- vapply(cols, function(k) !(is.na(u[[k]]) & is.na(v[[k]])) & (is.na(u[[k]]) | is.na(v[[k]]) | u[[k]] != v[[k]]), logical(length(both)))
  list(rows = u[rowSums(diff) > 0, keys, drop = FALSE], cols = colSums(diff)[colSums(diff) > 0],
       gone = a[!id(a) %in% both, keys, drop = FALSE], new = b[!id(b) %in% both, keys, drop = FALSE])
}
gate <- function(ok, label) { cat(if (ok) "  ok    " else "  FAILED", label, "\n"); if (!ok) failed <<- c(failed, label) }
failed <- character(0)

cat("mode:", if (confirm) "APPLY (commits)" else "DRY RUN (rolls back)", "\n")
x("BEGIN")
done <- FALSE
tryCatch({
  x("SET LOCAL lock_timeout = '5s'"); x("SET LOCAL statement_timeout = '120s'"); x("SET LOCAL work_mem = '128MB'")

  cat("\n== 1. season match\n")
  ids <- q("WITH p AS MATERIALIZED (SELECT DISTINCT s.game_year, l.team_id, l.player_id, l.lineup_hash, coalesce(l.is_on_verdict,0)::int AS k
                                      FROM basketball_test.lineups_lookup l JOIN basketball_test.schedule s USING (game_id)),
                 g AS MATERIALIZED (SELECT DISTINCT d.game_id, s.game_year, d.team_id, h.lineup_hash
                                      FROM basketball_test.df_pts_poss_lineups_longer_mv d JOIN basketball_test.schedule s USING (game_id)
                                      CROSS JOIN LATERAL (VALUES (d.lineup_hash), (d.credit_lineup_hash)) h(lineup_hash))
            SELECT DISTINCT g.game_id, g.game_year FROM g
              JOIN p ON p.team_id = g.team_id AND p.lineup_hash = g.lineup_hash AND p.game_year <> g.game_year
             WHERE NOT EXISTS (SELECT 1 FROM p o WHERE o.game_year = g.game_year AND o.team_id = g.team_id
                                AND o.lineup_hash = g.lineup_hash AND o.player_id = p.player_id AND o.k = p.k)
             ORDER BY 1")
  cat("games to refresh:", paste(sprintf("%s: %d", names(table(ids$game_year)), table(ids$game_year)), collapse = ", "), "\n")
  arr <- sprintf("ARRAY[%s]::int4[]", paste(ids$game_id, collapse = ","))
  pg <- sprintf("SELECT * FROM basketball_test.player_four_factors_by_game WHERE game_id = ANY(%s)", arr)
  tabs <- c(onoff = "SELECT * FROM basketball_test.onoff_default_mv", ff = "SELECT * FROM basketball_test.player_advanced_stats_mv")
  before <- c(list(game = q(pg)), lapply(tabs, q))
  for (f in c("refresh_player_four_factors_by_game_for_games", "refresh_onoff_default_for_games", "refresh_player_advanced_stats_for_games"))
    run_file(file.path("sql/functions", paste0(f, ".sql")))
  took("per-game refresh", q(sprintf("SELECT basketball_test.refresh_player_four_factors_by_game_for_games(%s)", arr)))
  took("On/Off season refresh", q(sprintf("SELECT basketball_test.refresh_onoff_default_for_games(%s)", arr)))
  took("Four Factors season refresh", q(sprintf("SELECT basketball_test.refresh_player_advanced_stats_for_games(%s)", arr)))
  after <- c(list(game = q(pg)), lapply(tabs, q))

  roster <- q("SELECT DISTINCT s.game_year, fr.team_id, fr.player_id FROM basketball_test.full_rosters fr JOIN basketball_test.schedule s USING (game_id)")
  key <- c("game_id", "team_id", "player_id", "is_on_key", "type_lineup", "own_starters", "opp_starters")
  if (anyDuplicated(before$game[key])) key <- c(key, "num_starters")
  g <- changed(before$game, after$game, key)
  touched <- rbind(g$rows, g$gone, g$new)
  touched$game_year <- ids$game_year[match(touched$game_id, ids$game_id)]
  listed <- paste(touched$game_year, touched$team_id, touched$player_id) %in% paste(roster$game_year, roster$team_id, roster$player_id)
  cat(sprintf("per-game rows: %d changed, %d removed, %d new\n", nrow(g$rows), nrow(g$gone), nrow(g$new)))
  cat("rostered players touched:", paste(sort(unique(touched$player_id[listed])), collapse = " "),
      "| games:", paste(sort(unique(touched$game_id[listed])), collapse = " "), "\n")
  gate(all(touched$is_on_key == 0), "no ON row changed")
  gate(setequal(unique(touched$player_id[listed]), EXPECTED_PLAYERS), "only the expected rostered players changed")
  gate(nrow(g$new) == 0, "no per-game row was added")
  for (t in names(tabs)) {
    k <- if (t == "onoff") c("Year", "team_id", "player_id") else c("game_year", "team_id", "player_id")
    d <- changed(before[[t]], after[[t]], k)
    value <- d$cols[!grepl("^pr_", names(d$cols))]
    cat(sprintf("\n%s season table: %d of %d rows differ, %d gone, %d new\n", t, nrow(d$rows), nrow(before[[t]]), nrow(d$gone), nrow(d$new)))
    cat("  columns:", paste(sprintf("%s (%d)", names(d$cols), d$cols), collapse = ", "), "\n")
    gate(nrow(d$gone) == 0 && nrow(d$new) == 0, paste(t, "keeps its players"))
    gate(all(value <= length(EXPECTED_PLAYERS)), paste(t, "values change for the expected players only"))
    show <- function(z) z[z$player_id %in% EXPECTED_PLAYERS & z[[k[1]]] == 2026, intersect(names(z), c("player_id", "Net RTG Diff", "Off Net RTG", "OFF Poss", "minutes", "off_off_poss", "def_off_poss", "off_off_ts", "def_off_ts", "Off TS% Diff", "Def TS% Diff"))]
    print(rbind(cbind(when = "before", show(before[[t]])), cbind(when = "after", show(after[[t]]))), row.names = FALSE)
  }

  cat("\n== 2. win_prob_states period\n")
  x("SET LOCAL statement_timeout = '300s'")
  states <- function(lg) q(sprintf("SELECT * FROM basketball_test.win_prob_states('%s', NULL)", lg))
  gids <- list(il = q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home AND game_year = 2027 ORDER BY 1")$game_id,
               euro = q("SELECT game_id FROM euroleague.final_schedule WHERE is_home AND game_year = 2026 ORDER BY 1")$game_id)
  probs <- function(lg) q(sprintf("SELECT g AS game_id, p.possession_no, p.home_win_probability AS v FROM unnest(ARRAY[%s]::int4[]) g
                                     CROSS JOIN LATERAL basketball_test.game_win_probability('%s', g) p", paste(gids[[lg]], collapse = ","), lg))
  s0 <- lapply(c(il = "il", euro = "euro"), states); p0 <- lapply(c(il = "il", euro = "euro"), probs)
  run_file("sql/migrations/2026-12-14_win_prob_states_period.sql")
  for (lg in c("il", "euro")) {
    s1 <- states(lg); p1 <- probs(lg)
    d <- changed(s0[[lg]], s1, c("game_id", "possession_no"))
    cat(sprintf("%s: %d of %d states differ in %d of %d games; columns %s\n", lg, nrow(d$rows), nrow(s1), length(unique(d$rows$game_id)),
                length(unique(s1$game_id)), paste(sprintf("%s (%d)", names(d$cols), d$cols), collapse = ", ")))
    gate(nrow(d$gone) == 0 && nrow(d$new) == 0, paste(lg, "keeps every possession"))
    gate(all(names(d$cols) %in% c("period", "seconds_left", "home_score", "away_score")), paste(lg, "only the period, its clock and the score at its start change"))
    sc <- max(c(0, d$cols[names(d$cols) %in% c("home_score", "away_score")]))
    gate(sc <= 0.0005 * nrow(s1), sprintf("%s: the starting score changes for %d possession(s)", lg, sc))
    back <- function(s) { s <- s[order(s$game_id, s$possession_no), ]; sum(diff(s$period) < 0 & diff(s$game_id) == 0) }
    cat(sprintf("  period going backwards: %d -> %d\n", back(s0[[lg]]), back(s1)))
    m <- merge(p0[[lg]], p1, by = c("game_id", "possession_no")); gap <- abs(m$v.x - m$v.y)
    cat(sprintf("  win chance, current season: %d of %d points move; largest %.1f percentage points, over 2: %d, over 5: %d\n",
                sum(gap > 1e-9), nrow(m), 100 * max(gap), sum(gap > 0.02), sum(gap > 0.05)))
    print(quantile(gap[gap > 1e-9], c(.5, .9, .99)))
  }
  if (length(failed)) stop("gates failed: ", paste(failed, collapse = "; "))
  if (confirm) x("UPDATE basketball_test.app_meta SET value = to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), updated_at = now() WHERE key = 'etl_full_last_success'")
  done <- TRUE
}, finally = {
  if (done && confirm) { x("COMMIT"); cat("\nCOMMITTED\n") } else { x("ROLLBACK"); cat("\nROLLED BACK, nothing changed\n") }
})
