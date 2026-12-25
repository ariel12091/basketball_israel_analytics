# Fit the win-probability model: docs/shared_definitions.md, "Win probability".
#
# Reads every possession of both leagues from basketball_test.win_prob_states()
# (the single definition of the model's inputs), fits the six constants by
# maximum likelihood, and checks the model out of sample: each season is
# predicted by a fit on all the others, and a side that fell below x% must win
# about x% of the time. v2 (2026-11-24): Israeli and EuroLeague/EuroCup each
# have a home advantage, and the rating term counts only once both teams have
# played RATING_MIN_GAMES regular-season games (win_prob_states reports them).
# The rating's shrinkage K is fixed at RATING_SHRINK_POSS, not fitted (2026-11-25).
# v3 (2026-12-05, user): every game starts even. No home advantage and no rating
# term (h, h euro and k are stored as 0), and the opening possession carries no
# ball term, so tip-off reads 50% and the chance moves with the game only. Only
# sigma, c and b are fitted. Pre-game strength did help out of sample (log loss
# 0.438 vs 0.469 on a full season) but its opening odds looked arbitrary.
# Steal (2026-12-24, user): a possession that starts right after a stolen
# turnover (win_prob_states.after_steal) adds steal_value x ball to the margin;
# steal_value is fitted with sigma, c and b, one value for both leagues.
#
# Usage (from the repo root):
#   Rscript scripts/fit_win_probability.R           read-only, prints the fit
#   Rscript scripts/fit_win_probability.R --write   also stores it as the active
#                                                   row of win_prob_model (ETL role),
#                                                   then refreshes the player ratings
#   ... --write --no-rating-refresh                 store the fit, leave the ratings
#
# The player ratings (docs/shared_definitions.md, "True PIR") value each play
# with the active fit's ball_value and steal_value, so a new fit changes every
# game's rating counts. After --write the script refreshes them: Israeli one
# season per transaction in the ETL's Phase 4 order (player_traditional_by_game,
# default_clutch_player_totals_by_game, player_stats_actions_by_game, then the
# season table), EuroLeague 20 games per transaction (player_rating_actions),
# then its two small tables and the read views (refresh_app_materialized_views(),
# as a load does) in one. Every row of those tables is deleted and written
# again, which leaves each about twice its size (CLAUDE.md, "A migration that
# UPDATEs every row"), so the script ends with VACUUM (FULL, ANALYZE) on each
# and prints the sizes. VACUUM FULL locks a table while it runs (seconds to a
# minute each): run a refit at a quiet hour.
# It then advances the Israeli data version; EuroLeague's moves only with a load
# (pages there show the new ratings after the next load or the 1 h CDN expiry).
#   WIN_PROB_STATES=<file.rds>  fit the states apply_win_probability.R saved
#                               (WIN_PROB_DUMP), e.g. before applying a change

suppressMessages({library(DBI); library(RPostgres); library(data.table)})
write_fit <- "--write" %in% commandArgs(trailingOnly = TRUE)
refresh_ratings <- write_fit && !"--no-rating-refresh" %in% commandArgs(trailingOnly = TRUE)
RATING_MIN_GAMES <- 3L # out of sample, strength hurt in teams' first two games (2026-11-24)
# Fitted, K came out near 90 possessions, which took a team's first 4 games almost at
# face value (game 446: 74% before tip-off on +18 against -18, lost by 36). Fixed at
# 300 it scored better out of sample on teams 3-5 games in and no worse overall.
RATING_SHRINK_POSS <- 300
from_dump <- Sys.getenv("WIN_PROB_STATES", "")
if (nzchar(from_dump) && write_fit) stop("--write fits the live states only")
readRenviron(if (write_fit) "etl/.Renviron" else "app/.Renviron")
con <- if (!nzchar(from_dump)) dbConnect(RPostgres::Postgres(), host = Sys.getenv("PG_HOST"),
  port = if (write_fit) 5432L else as.integer(Sys.getenv("PG_PORT")),
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"),
  sslmode = Sys.getenv("PG_SSLMODE", "require"), connect_timeout = 15L, bigint = "numeric")
if (!is.null(con)) on.exit(dbDisconnect(con))
# Every EuroLeague state takes ~4 minutes to read since the steal flag (2026-12-24),
# over the ETL role's 2-minute limit.
if (!is.null(con)) dbExecute(con, "SET statement_timeout = '1200s'")

league_label <- c(il = "IL", euro = "")
ps <- rbindlist(lapply(names(league_label), function(lg) {
  s <- if (nzchar(from_dump)) as.data.table(readRDS(from_dump))[league == lg]
       else as.data.table(dbGetQuery(con, "SELECT * FROM basketball_test.win_prob_states($1, NULL)", params = list(lg)))
  s[is_final == FALSE, .(season = trimws(paste(league_label[[lg]], season)), game_id, euro = lg == "euro", quarter = period,
                         t = as.numeric(seconds_left), m = as.numeric(home_score - away_score),
                         s = ifelse(possession_no == 1L, 0, ifelse(home_has_ball, 1, -1)), stl = after_steal, neutral, home_won,
                         cnH = as.numeric(home_prior_net), cpH = as.numeric(home_prior_poss),
                         cnA = as.numeric(away_prior_net), cpA = as.numeric(away_prior_poss),
                         rated = pmin(home_prior_games, away_prior_games) >= RATING_MIN_GAMES)]
}))

wp <- function(p, d) {
  dr <- ifelse(d$rated, 100 * (d$cnH / (d$cpH + p[["K"]]) - d$cnA / (d$cpA + p[["K"]])), 0)
  mu <- ifelse(d$neutral, 0, ifelse(d$euro, p[["he"]], p[["h"]])) + p[["k"]] * dr
  z <- (d$m + p[["b"]] * d$s + p[["sv"]] * d$s * d$stl + mu * d$t / 2400) / (p[["sigma"]] * sqrt((d$t + p[["c"]]) / 2400))
  pmin(pmax(pnorm(z), 1e-6), 1 - 1e-6)
}
fit <- function(d) {
  start <- c(sigma = 16, c = 30, b = 0.5, sv = 0.2)
  full <- function(par) c(par, h = 0, k = 0, he = 0, K = RATING_SHRINK_POSS)
  f <- function(par) { q <- wp(full(par), d); -sum(ifelse(d$home_won, log(q), log(1 - q))) }
  o <- optim(start, f, method = "L-BFGS-B", lower = c(5, 1, -3, -3), upper = c(40, 600, 3, 3),
             control = list(parscale = c(10, 30, 0.5, 0.5)))
  if (o$convergence != 0) stop("fit did not converge: ", o$message)
  full(o$par)
}
ll <- function(q, y) -mean(y * log(q) + (1 - y) * log(1 - q))

out <- character()
say <- function(...) { line <- paste0(...); cat(line, "\n"); out <<- c(out, line) }
games <- uniqueN(ps[, .(season, game_id)])   # game ids are per league: count them by season
say("Possession states: ", nrow(ps), " in ", games, " games")
by_season <- ps[, .(games = uniqueN(game_id), states = .N), by = season][order(season)]
print(by_season)

# Out of sample: each season predicted by a fit on all the other seasons.
oos <- rbindlist(lapply(sort(unique(ps$season)), function(sn) {
  te <- ps[season == sn]; p <- fit(ps[season != sn])
  data.table(season = sn, game_id = te$game_id, y = as.numeric(te$home_won), q = wp(p, te))
}))
say("Out of sample log loss: ", paste(oos[, sprintf("%s %.3f", season[1], ll(q, y)), by = season]$V1, collapse = ", "))
oos[, qw := ifelse(y == 1, q, 1 - q)]
per <- oos[, .(low = min(qw), d2 = any(q < .02 | q > .98), d5 = any(q < .05 | q > .95), d10 = any(q < .1 | q > .9)),
           by = .(season, game_id)]
for (x in c(2, 5, 10)) {
  n <- per[get(paste0("d", x)) == TRUE, .N]; won <- per[low < x / 100, .N]
  say(sprintf("Comebacks out of sample: below %d%%, %d of %d games (%.1f%%)", x, won, n, 100 * won / n))
}

p <- fit(ps)
cat("\nFit on every season:\n"); print(signif(p, 6))

if (write_fit) {
  dbBegin(con)
  dbExecute(con, "UPDATE basketball_test.win_prob_model SET active = FALSE WHERE active")
  id <- dbGetQuery(con, "
    INSERT INTO basketball_test.win_prob_model (fitted_on, seasons, games, possession_states, sigma, c_seconds,
      home_advantage, home_advantage_euro, rating_weight, rating_shrink_poss, rating_min_games, ball_value, steal_value, checks, active)
    VALUES (current_date, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, TRUE) RETURNING fit_id",
    params = list(paste(by_season$season, collapse = ", "), games, nrow(ps), p[["sigma"]], p[["c"]], p[["h"]], p[["he"]],
                  p[["k"]], p[["K"]], RATING_MIN_GAMES, p[["b"]], p[["sv"]], paste(out, collapse = "\n")))$fit_id
  dbCommit(con)
  cat("\nStored as the active fit, fit_id", id, "\n")
}

if (refresh_ratings) {
  x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
  arr <- function(v) paste0("{", paste(v, collapse = ","), "}")
  secs <- function(t0) as.numeric(difftime(Sys.time(), t0, units = "secs"))
  in_txn <- function(...) {
    x("BEGIN"); x("SET LOCAL statement_timeout = '30min'"); x("SET LOCAL work_mem = '256MB'")
    tryCatch({ for (s in c(...)) x(s); x("COMMIT") }, error = function(e) { x("ROLLBACK"); stop(e) })
  }
  cat("\nRefreshing the player ratings for the new fit\n")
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
  # Give back the space the rewrite left (one statement per table, outside a
  # transaction, as VACUUM requires).
  rewritten <- c("basketball_test.player_traditional_by_game", "basketball_test.default_clutch_player_totals_by_game",
                 "basketball_test.player_stats_actions_by_game", "basketball_test.player_traditional_stats_mv",
                 "euroleague.player_rating_actions", "euroleague.player_traditional_by_game",
                 "euroleague.default_clutch_player_totals_by_game")
  size <- function(tb) dbGetQuery(con, "SELECT pg_size_pretty(pg_total_relation_size($1::regclass)) AS s", params = list(tb))$s
  x("SET lock_timeout = '10s'")
  for (tb in rewritten) {
    before <- size(tb); t0 <- Sys.time()
    x(sprintf("VACUUM (FULL, ANALYZE) %s", tb))
    cat(sprintf("  %s: %s -> %s (%.0fs)\n", tb, before, size(tb), secs(t0)))
  }
  x("RESET lock_timeout")
}

# FIT_OUT=<file.rds>: save the fit on every season (to test it before --write).
if (nzchar(Sys.getenv("FIT_OUT"))) saveRDS(list(p = p, checks = out, seasons = paste(by_season$season, collapse = ", "),
                                               games = games, states = nrow(ps)), Sys.getenv("FIT_OUT"))
