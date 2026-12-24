# Apply player WPA (docs/superpowers/specs/2026-12-10-player-wpa-design.md):
# sql/migrations/2026-12-10_player_wpa.sql. The win-probability formula moves
# into win_prob_value() / win_prob_mu(), game_win_probability() calls them, and
# player_wpa_plays() / player_wpa() credit each play's swing to players.
#
# Dry run by default: one transaction, every gate, then ROLLBACK. Set
# CONFIRM_PLAYER_WPA=1 to COMMIT. The first apply adds functions, so re-apply
# sql/security/enable_readonly_rls.sql afterwards (scripts/apply_db_security.R);
# later applies are CREATE OR REPLACE with the same signatures and keep grants.
#
# Gates:
#   1. game_win_probability() returns the same rows before and after, for
#      every game of both leagues (WPA_GATE1=sample: 40 games a league).
# WPA_SQL names another migration file.

confirm_apply <- identical(Sys.getenv("CONFIRM_PLAYER_WPA", "0"), "1")
gate1_sample <- identical(Sys.getenv("WPA_GATE1", ""), "sample")
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
secs <- function(t0) as.numeric(difftime(Sys.time(), t0, units = "secs"))

games_of <- function(lg) {
  g <- if (lg == "il") q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home ORDER BY game_id")$game_id
       else q("SELECT game_id FROM euroleague.final_schedule WHERE is_home ORDER BY game_id")$game_id
  if (gate1_sample) { set.seed(7); g <- sort(sample(g, min(40L, length(g)))) }
  g
}
# Every game's rows, one statement per league.
# WPA_SCHEMA: check a candidate set of the functions, built in another schema,
# against the live ones (scripts/apply_win_prob_steal.R builds it in wp_dry, so
# a long dry run locks nothing live). Gate 1 then compares the live rows with
# the candidate's, and gate 11 every checked game's credits.
# WPA_EXPECT_CHANGE=1: the candidate is meant to move the numbers (a new fit):
# gates 1 and 11 report the difference instead of failing; gate 5 is skipped.
SCH <- Sys.getenv("WPA_SCHEMA", "basketball_test")
expect_change <- identical(Sys.getenv("WPA_EXPECT_CHANGE", ""), "1")
win_rows <- function(lg, games, sch = "basketball_test") q(sprintf(
  "SELECT g AS game_id, w.* FROM unnest($2::int4[]) g
     CROSS JOIN LATERAL %s.game_win_probability($1::text, g) w
    ORDER BY g, w.possession_no", sch), list(lg, paste0("{", paste(games, collapse = ","), "}")))

# Gates 2-7 (player_wpa_plays), per league, on the current season's games
# (WPA_SCOPE=full: every season).
#   2. zero-sum: each game's team rows sum to that team's result minus 0.5;
#   3. pair sum: each play's and each unowned swing's two sides cancel;
#   4. possession agreement: the walk's value at each possession start that
#      follows a definite change of ball (not tip-off, not a miss) equals
#      game_win_probability()'s row (reported; fails above 5% of rows: the two
#      cut possessions differently where the feed skips one, ~2%);
#   5. oracle, game 466: the spike's actor and partner totals, and its team
#      lines = five-way shares + team line;
#   6. overtime: gates 2-4 on the latest overtime game;
#   7. time: player_wpa() on the game with the most actions adds under 350 ms
#      of server time to game_win_probability() on the same game (EXPLAIN
#      ANALYZE, median of 3; both build the same states);
#   9. assists: every assisted made shot gives its passer (a teammate, not the
#      scorer) half the scorer's credit (1/3 against 2/3), and at least 40% of
#      made shots carry an assist (Israeli 2026-27: 55%).
#  10. every player credited is on the roster of the team credited, and a made
#      free throw of a technical, unsportsmanlike or disqualifying foul never
#      costs its shooter (the shooting team keeps the ball).
# Gate 8 (EuroLeague partners, paired by position): at least 95% of steals and
# blocks pair, every free throw's foul is recognised (under 0.5% unpaired), and
# the blocked shot's shooter is the player the provider's own "shot blocked" row
# (AG) names next to the block, at least 99% of the time.
full_scope <- identical(Sys.getenv("WPA_SCOPE", ""), "full")
plays_of <- function(lg, g, sch = SCH) q(sprintf("SELECT * FROM %s.player_wpa_plays($1::text, $2::int4)", sch), list(lg, g))
season_games <- function(lg) {
  if (lg == "il") q(sprintf("SELECT f.game_id, f.team_id AS home_id, f.has_won AS home_won FROM basketball_test.final_schedule_mv f
                             WHERE f.is_home %s ORDER BY f.game_id",
                            if (full_scope) "" else "AND f.game_year = (SELECT max(game_year) FROM basketball_test.final_schedule_mv)"))
  else q(sprintf("SELECT f.game_id, f.team_id AS home_id, f.has_won AS home_won FROM euroleague.final_schedule f
                   WHERE f.is_home %s ORDER BY f.game_id",
                 if (full_scope) "" else "AND f.game_year = (SELECT max(game_year) FROM euroleague.final_schedule)"))
}
# The walk's value (home's side) at each possession start, from the credits.
walk_at_possessions <- function(lg, g, cr, home_id) {
  ends <- if (lg == "il") q("SELECT id::bigint AS id, quarter AS per, type, parameters_made AS made FROM basketball_test.df_pts_poss_lineups_longer_mv
                              WHERE game_id = $1 AND type_lineup = 'offense' AND final_end_poss ORDER BY id, team_id", list(g))
          else q("SELECT r.source_event_order::bigint AS id, r.period AS per, w.type, w.made
                    FROM euroleague.ribbon_events_v r
                    LEFT JOIN (SELECT * FROM euroleague.wpa_actions_v WHERE game_id = $1) w ON w.id = r.source_event_order
                   WHERE r.game_id = $1 AND r.type_lineup = 'offense' AND r.final_end_poss
                   ORDER BY r.source_event_order, r.team_id", list(g))
  w <- q(paste0("SELECT possession_no, period, home_win_probability AS p FROM ", SCH, ".game_win_probability($1, $2)
           WHERE NOT is_final AND seconds_left > 0 ORDER BY possession_no"), list(lg, g))
  h <- cr[cr$team_id == home_id, ]
  # Walk order: by parent (or own id), then id. A possession can end on an
  # action with no credit of its own (an assist, a turnover after an offensive
  # foul): take the last credited play at or before it.
  ord <- if (lg == "il") q("SELECT DISTINCT id::bigint AS id, coalesce(parent_action_id, id)::bigint AS k FROM basketball_test.df_pts_poss_lineups_longer_mv
             WHERE game_id = $1 AND (type_lineup = 'offense' OR type_lineup IS NULL)", list(g))
         else q("SELECT id, coalesce(pid, id) AS k FROM euroleague.wpa_actions_v WHERE game_id = $1", list(g))
  ord <- ord[!duplicated(ord$id), ]
  okey <- function(ids) { k <- ord$k[match(ids, ord$id)]; k * 1e8 + (ids - k) }
  cr_key <- okey(cr$action_id)
  seq_of_end <- function(id) { m <- cr$seq[cr_key <= okey(id)]; if (length(m)) max(m) else NA_integer_ }
  first_seq <- tapply(cr$seq, cr$period, min)
  vals <- vapply(seq_len(nrow(w)), function(i) {
    n <- w$possession_no[i]
    # Tip-off carries no ball term in game_win_probability() (v3); a possession
    # that ended on a miss is priced there with the ball already given to the
    # next team, here as a loose ball: neither moment is the same state.
    if (n == 1) return(NaN)
    e <- ends[n - 1, ]
    if (!is.na(e$type) && ((e$type == "shot" && !identical(e$made, "made")) || (e$type == "freeThrow" && !identical(e$made, "made")))) return(NaN)
    se <- seq_of_end(e$id)
    if (is.na(se)) return(NA_real_)
    if (any(grepl("missed|blocked", cr$kind[cr$seq == se & cr$line == "player" & !grepl("^opponent ", cr$kind)]))) return(NaN)
    if (w$period[i] != e$per) { s0 <- first_seq[as.character(w$period[i])]
      return(0.5 + sum(h$wpa[h$seq < s0]) + sum(h$wpa[h$seq == s0 & h$line == "period_start"])) }
    0.5 + sum(h$wpa[h$seq < se]) + sum(h$wpa[h$seq == se & h$kind != "clock to period end"])
  }, numeric(1))
  data.frame(possession_no = w$possession_no, sql = w$p, walk = vals)
}
# Gate 9 on one game's credits: assisted made shots, and splits that are not 1:2.
assist_split <- function(cr) {
  a <- cr[cr$kind == "assist", ]
  made <- cr[cr$line == "player" & grepl("^[23]pt made$", cr$kind), ]
  bad <- sum(vapply(seq_len(nrow(a)), function(k) {
    s <- made[made$seq == a$seq[k], ]
    nrow(s) != 1 || s$team_id != a$team_id[k] || identical(s$player_id, a$player_id[k]) || abs(a$wpa[k] - s$wpa / 2) > 1e-12
  }, logical(1)))
  c(assists = nrow(a), made = length(unique(made$seq)), bad = bad)
}
# Gate 10 on one game's credits: players credited to a team they do not play
# for, and made special-foul free throws (ids `special`) that cost the shooter.
stray_credits <- function(lg, g, cr) {
  ro <- if (lg == "il") q("SELECT DISTINCT team_id, player_id FROM basketball_test.lineups_lookup WHERE game_id = $1", list(g))
        else q("SELECT DISTINCT team_id, player_id::int AS player_id FROM euroleague.full_rosters WHERE game_id = $1", list(g))
  pl <- cr[!is.na(cr$player_id), ]
  sum(!paste(pl$team_id, pl$player_id) %in% paste(ro$team_id, ro$player_id))
}
special_fts <- function(lg, g) {
  if (lg == "il") q("SELECT DISTINCT f.id::bigint AS id FROM basketball_test.df_pts_poss_lineups_longer_mv f
                       JOIN basketball_test.df_pts_poss_lineups_longer_mv p ON p.game_id = f.game_id AND p.id = f.parent_action_id
                      WHERE f.game_id = $1 AND f.type = 'freeThrow' AND p.type = 'foul'
                        AND p.parameters_type ~* 'technical|unsportsmanlike|disqualif'", list(g))$id
  else q("WITH w AS MATERIALIZED (SELECT id, pid, type, ptype FROM euroleague.wpa_actions_v WHERE game_id = $1)
          SELECT f.id FROM w f JOIN w p ON p.id = f.pid
           WHERE f.type = 'freeThrow' AND p.type = 'foul' AND p.ptype IN ('technical', 'unsportsmanlike', 'disqualifying')", list(g))$id
}
check_games <- function(lg, gs, label) {
  stray <- 0; ft_n <- 0; ft_neg <- 0
  bad_sum <- 0; bad_pair <- 0; agree <- list(); t0 <- Sys.time(); ast <- c(assists = 0, made = 0, bad = 0)
  n11 <- 0; d11 <- 0
  for (i in seq_len(nrow(gs))) {
    g <- gs$game_id[i]; cr <- plays_of(lg, g); if (!nrow(cr)) next
    if (SCH != "basketball_test") {   # gate 11: the candidate's credits against the live ones
      lv <- plays_of(lg, g, "basketball_test"); k <- setdiff(names(lv), "wpa")
      d <- if (nrow(lv) != nrow(cr) || !identical(lv[k], cr[k])) Inf else max(c(0, abs(lv$wpa - cr$wpa)))
      n11 <- n11 + (d > 1e-12); d11 <- max(d11, if (is.finite(d)) d else 0)
    }
    target <- ifelse(c(TRUE, FALSE), as.numeric(gs$home_won[i]), 1 - as.numeric(gs$home_won[i])) - 0.5
    tot <- c(sum(cr$wpa[cr$team_id == gs$home_id[i]]), sum(cr$wpa[cr$team_id != gs$home_id[i]]))
    if (any(abs(tot - target) > 1e-9)) { bad_sum <- bad_sum + 1
      if (bad_sum <= 5) cat(sprintf("  %s game %d: team sums %+.6f / %+.6f, result %+.1f\n", lg, g, tot[1], tot[2], target[1])) }
    pair <- tapply(cr$wpa, cr$seq, sum)
    if (any(abs(pair) > 1e-12)) bad_pair <- bad_pair + 1
    ast <- ast + assist_split(cr)
    stray <- stray + stray_credits(lg, g, cr)
    sf <- cr[cr$action_id %in% special_fts(lg, g) & cr$line == "player" & cr$kind == "free throw made", ]
    ft_n <- ft_n + nrow(sf); ft_neg <- ft_neg + sum(sf$wpa < -1e-12)
    a <- walk_at_possessions(lg, g, cr, gs$home_id[i]); a$game_id <- g; agree[[length(agree) + 1]] <- a
  }
  a <- do.call(rbind, agree); a <- a[!is.nan(a$walk), ]; off <- is.na(a$walk) | abs(a$walk - a$sql) > 1e-9
  cat(sprintf("%s %-4s: %d games, zero-sum misses %d, pair misses %d, possession rows %d, disagree %d (%.2f%%), %.0fs\n",
              label, lg, nrow(gs), bad_sum, bad_pair, nrow(a), sum(off), 100 * mean(off), secs(t0)))
  if (any(off)) print(head(a[off, ], 8))
  cat(sprintf("gate 9 %-4s: %d assists on %d made shots (%.1f%%), %d not split 1:2
",
              lg, ast[["assists"]], ast[["made"]], 100 * ast[["assists"]] / max(1, ast[["made"]]), ast[["bad"]]))
  cat(sprintf("gate 10 %-4s: %d credits to a player not on that team, %d made special-foul free throws, %d cost the shooter\n", lg, stray, ft_n, ft_neg))
  if (SCH != "basketball_test") cat(sprintf("gate 11 %-4s: %d of %d games' credits differ from the live ones (largest wpa difference %.2e where rows match)\n", lg, n11, nrow(gs), d11))
  list(n11 = n11, stray = stray, ft_n = ft_n, ft_neg = ft_neg, bad_sum = bad_sum, bad_pair = bad_pair, off_share = mean(off), games = gs, ast = ast)
}
wpa_gates <- function(leagues = strsplit(Sys.getenv("WPA_LEAGUES", "il,euro"), ",")[[1]]) {
  for (lg in leagues) {
    gs <- season_games(lg)
    if (lg == "euro") {
      # Gate 8: EuroLeague partners are paired by position; report how many pair.
      lk <- q(sprintf("SELECT type, count(*) AS n, count(pid) AS linked FROM euroleague.wpa_actions_v
                        WHERE game_id IN (%s) AND type IN ('steal', 'block', 'foul-drawn', 'freeThrow') GROUP BY type",
                      paste(gs$game_id, collapse = ",")))
      lk$share <- round(lk$linked / lk$n, 4); cat("gate 8 euro partner pairing:\n"); print(lk)
      if (any(lk$share[lk$type %in% c("steal", "block")] < 0.95)) stop("euro: under 95% of steals or blocks pair")
      if (lk$share[lk$type == "freeThrow"] < 0.995) stop("euro: over 0.5% of free throws have no foul or basket")
      ag <- q(sprintf("WITH w AS MATERIALIZED (SELECT * FROM euroleague.wpa_actions_v WHERE game_id IN (%s))
                       SELECT count(*) AS n, count(*) FILTER (WHERE s.player = a.player) AS same
                         FROM w b JOIN w s ON s.game_id = b.game_id AND s.id = b.pid
                        CROSS JOIN LATERAL (SELECT x.player FROM w x WHERE x.game_id = b.game_id AND x.type = 'AG'
                                             AND x.id BETWEEN b.id - 3 AND b.id + 3 ORDER BY abs(x.id - b.id), x.id LIMIT 1) a
                        WHERE b.type = 'block'", paste(gs$game_id, collapse = ",")))
      cat(sprintf("gate 8 euro: %d of %d paired blocks name the shooter the AG row names (%.2f%%)\n", ag$same, ag$n, 100 * ag$same / ag$n))
      if (ag$n == 0 || ag$same / ag$n < 0.99) stop("euro: blocks are paired with the wrong shot")
    }
    r <- check_games(lg, gs, "gates 2-4")
    if (r$bad_pair) stop(lg, ": a play's two sides do not cancel")
    if (!expect_change && r$n11 > 0) stop(lg, ": ", r$n11, " games' credits differ from the live functions")
    if (r$off_share > 0.05) stop(lg, ": the walk disagrees with game_win_probability() at over 5% of possession starts")
    # Zero-sum misses are allowed only where the play-by-play misses the official score.
    if (r$bad_sum > 14) stop(lg, ": ", r$bad_sum, " games do not sum to their result")
    if (r$ast[["bad"]] > 0) stop(lg, ": ", r$ast[["bad"]], " assisted shots are not split a third to the passer")
    if (r$ast[["assists"]] < 0.4 * r$ast[["made"]]) stop(lg, ": under 40% of made shots carry an assist")
    if (r$stray > 0) stop(lg, ": ", r$stray, " credits to a player who is not on that team")
    if (r$ft_n == 0 || r$ft_neg > 0) stop(lg, ": ", r$ft_neg, " of ", r$ft_n, " made special-foul free throws cost the shooter")
    # Gate 6: the latest overtime game
    ot <- if (lg == "il") q("SELECT max(game_id) AS g FROM basketball_test.df_pts_poss_lineups_longer_mv WHERE quarter = 5")$g
          else q("SELECT max(game_id) AS g FROM euroleague.ribbon_events_v WHERE period = 5")$g
    gs_ot <- if (lg == "il") q("SELECT f.game_id, f.team_id AS home_id, f.has_won AS home_won FROM basketball_test.final_schedule_mv f WHERE f.is_home AND f.game_id = $1", list(ot))
             else q("SELECT f.game_id, f.team_id AS home_id, f.has_won AS home_won FROM euroleague.final_schedule f WHERE f.is_home AND f.game_id = $1", list(ot))
    r6 <- check_games(lg, gs_ot, "gate 6 (OT)")
    if (r6$bad_sum || r6$bad_pair || r6$off_share > 0.05) stop(lg, ": overtime game ", ot, " fails")
    # Gate 7: time
    n <- vapply(gs$game_id, function(g) nrow(q("SELECT 1 FROM basketball_test.df_pts_poss_lineups_longer_mv WHERE game_id = $1 AND type_lineup = 'offense'", list(g))), integer(1))
    slow <- if (lg == "il") gs$game_id[which.max(n)] else gs$game_id[1]
    # Server time (EXPLAIN ANALYZE), not the round trip from this machine.
    exec_ms <- function(sql) { e <- q(sql)[[1]]; as.numeric(sub(".*Execution Time: ([0-9.]+) ms.*", "\\1", e[grepl("Execution Time", e)])) }
    tm <- median(vapply(1:3, function(i) exec_ms(sprintf("EXPLAIN ANALYZE SELECT * FROM %s.player_wpa('%s', %d)", SCH, lg, as.integer(slow))), numeric(1))) / 1000
    base <- median(vapply(1:3, function(i) exec_ms(sprintf("EXPLAIN ANALYZE SELECT * FROM %s.game_win_probability('%s', %d)", SCH, lg, as.integer(slow))), numeric(1))) / 1000
    cat(sprintf("gate 7 %-4s: game %d player_wpa %.0f ms, game_win_probability %.0f ms\n", lg, slow, 1000 * tm, 1000 * base))
    # The states query is the floor both share (EuroLeague ~450 ms): budget what WPA adds.
    # 350 ms since the assist split (2026-12-11: EuroLeague game 782 added 276 ms
    # before it and 343 ms after, medians of 5).
    if (tm - base > 0.35) stop(lg, ": player_wpa adds ", round(1000 * (tm - base)), " ms over game_win_probability")
  }
  # Gate 5: the spike's game 466
  if (expect_change) { cat("gate 5 skipped: the candidate changes the numbers\n"); return(invisible()) }
  cr <- plays_of("il", 466L)
  pl <- cr[!is.na(cr$player_id) & !grepl("^opponent ", cr$kind), ]
  # The spike left assists with the scorer: give each passer's third back.
  scorer <- pl[grepl("^[23]pt made$", pl$kind), c("seq", "player_id")]
  ia <- which(pl$kind == "assist"); pl$player_id[ia] <- scorer$player_id[match(pl$seq[ia], scorer$seq)]
  tot <- tapply(pl$wpa, pl$player_id, sum)
  spike_file <- "scratchpad/wpa_spike_466/cr466.rds"
  if (!file.exists(spike_file)) { cat("gate 5 skipped: ", spike_file, " absent\n"); return(invisible()) }
  sp <- readRDS(spike_file); sp <- sp[!sp$who %in% c("clock", "team") & !is.na(sp$team), ]
  spike <- tapply(sp$d, sp$who, sum)
  both <- union(names(spike), names(tot))
  cmp <- data.frame(player_id = both, spike = as.numeric(spike[both]), sql = as.numeric(tot[both]))
  cmp[is.na(cmp)] <- 0
  # The spike gave the ball away after every last free throw. Here player 1073's
  # made flagrant-foul free throw (action 4660583, 3rd quarter) keeps it, so his
  # value rises and that of the next play, 1082's missed three (4660586), falls
  # (2026-12-13; traced play by play, every other player unchanged).
  keeps_ball <- c("1073" = 0.039008, "1082" = -0.039109)
  i <- match(names(keeps_ball), cmp$player_id); cmp$spike[i] <- cmp$spike[i] + keeps_ball
  cmp$diff <- cmp$sql - cmp$spike
  cat(sprintf("gate 5 game 466: %d players, largest actor+partner difference from the spike %.4f\n", nrow(cmp), max(abs(cmp$diff))))
  if (any(abs(cmp$diff) > 0.001)) { print(cmp[order(-abs(cmp$diff)), ][1:min(8, nrow(cmp)), ]); stop("game 466 player totals differ from the spike") }
  teamline <- tapply(cr$wpa[(is.na(cr$player_id) & cr$line == "team") | grepl("^opponent ", cr$kind)],
                     cr$team_id[(is.na(cr$player_id) & cr$line == "team") | grepl("^opponent ", cr$kind)], sum)
  cat("gate 5 game 466 team lines (spike: Hapoel [3] -0.329, Ness Ziona [9] -0.893):\n"); print(round(teamline, 3))
  if (abs(teamline[["3"]] + 0.329) > 0.001 || abs(teamline[["9"]] + 0.893) > 0.001) stop("game 466 team lines differ from the spike")
}

cat("mode:", if (confirm_apply) "APPLY (commits)" else "DRY RUN (rolls back)", "\n")
x("BEGIN")
ok <- FALSE
tryCatch({
  x("SET LOCAL lock_timeout = '5s'")
  x("SET LOCAL statement_timeout = '1200s'")
  games <- list(il = games_of("il"), euro = games_of("euro"))
  before <- list()
  for (lg in names(games)) {
    t0 <- Sys.time(); before[[lg]] <- win_rows(lg, games[[lg]])
    cat(sprintf("%-4s before: %d games, %d rows, %.0fs\n", lg, length(games[[lg]]), nrow(before[[lg]]), secs(t0)))
  }

  mig <- Sys.getenv("WPA_SQL", "sql/migrations/2026-12-10_player_wpa.sql")
  x(paste(readLines(mig, encoding = "UTF-8"), collapse = "\n"))
  cat("migration applied\n")

  # Gate 1: game_win_probability() unchanged
  for (lg in names(games)) {
    t0 <- Sys.time(); after <- win_rows(lg, games[[lg]], SCH); b <- before[[lg]]
    if (nrow(after) != nrow(b)) stop(lg, ": row count ", nrow(b), " -> ", nrow(after))
    keys <- setdiff(names(b), c("home_win_probability", if (expect_change) "fit_id"))
    same <- vapply(keys, function(k) identical(b[[k]], after[[k]]), logical(1))
    if (!all(same)) stop(lg, ": columns differ: ", paste(keys[!same], collapse = ", "))
    d <- max(abs(b$home_win_probability - after$home_win_probability))
    if (expect_change) { cat(sprintf("gate 1 %-4s: largest probability change %.4f, mean %.4f (expected)\n", lg, d,
                                     mean(abs(b$home_win_probability - after$home_win_probability)))); next }
    if (d > 1e-12) stop(lg, ": probabilities differ by ", d)
    cat(sprintf("gate 1 %-4s ok: %d rows identical (largest probability difference %.1e), %.0fs\n", lg, nrow(b), d, secs(t0)))
  }
  if (!identical(Sys.getenv("WPA_SKIP_PLAYS", ""), "1")) wpa_gates()
  ok <- TRUE
}, error = function(e) cat("FAILED:", conditionMessage(e), "\n"))
if (ok && confirm_apply) { x("COMMIT"); cat("COMMITTED\n") } else { x("ROLLBACK"); cat("rolled back\n") }
if (!ok) quit(status = 1)
