# Fit the player rating's free-throw and bonus constants, one row per league
# (docs/shared_definitions.md, "True PIR"; design
# docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md).
#
# Reads every game's trips and team fouls from player_rating_trips() (the one
# owner of how a trip and a team foul are recognised) and fits:
#   p_first, p_last, p_and1, p_special, p_tech  make rates by free-throw class
#   c_bonus  the mean, over fouls committed before the bonus, of the smooth
#            model's credit: scale x m x the rise in the expected number of
#            bonus fouls still to come in the period, fouls arriving at the
#            league's team-foul rate per minute left (Q1-Q4, 10 bins), m = the
#            extra value a foul in the bonus brings (the share of in-bonus
#            fouls that bring a trip only because of the bonus, times a
#            two-shot trip's expected value), scale = least squares of the
#            bonus value that actually followed on the model.
#
# Usage (from the repo root; port 5432, the ETL role):
#   Rscript scripts/fit_rating_play_constants.R           read-only, prints the fit
#   ... --write   with CONFIRM_RATING_CONSTANTS=1: upsert the rows, then (live
#                 schema) re-rate every game; --no-rating-refresh skips that
#   RATING_SCHEMA=rating_dry   read and write the dry-run copies
#   RATING_LEAGUES=il,euro     RATING_SEASONS=2026 (game_year list; default all)
#   RATING_GAME_LIMIT=20       the first N games only (a smoke run; never with --write)
# Reading every season of both leagues is heavy: tell the user first.

args <- commandArgs(TRUE)
write_fit <- "--write" %in% args
if (write_fit && !identical(Sys.getenv("CONFIRM_RATING_CONSTANTS"), "1")) stop("--write needs CONFIRM_RATING_CONSTANTS=1")
if (write_fit && nzchar(Sys.getenv("RATING_GAME_LIMIT"))) stop("--write fits whole seasons: unset RATING_GAME_LIMIT")
schema <- Sys.getenv("RATING_SCHEMA", "basketball_test")
if (!schema %in% c("basketball_test", "rating_dry")) stop("RATING_SCHEMA must be basketball_test or rating_dry")
leagues <- strsplit(Sys.getenv("RATING_LEAGUES", "il,euro"), ",")[[1]]
seasons <- Sys.getenv("RATING_SEASONS", "")
seasons <- if (nzchar(seasons)) as.integer(strsplit(seasons, ",")[[1]]) else integer()

readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)

b <- q("SELECT ball_value FROM basketball_test.win_prob_model WHERE active")$ball_value
if (length(b) != 1) stop("no single active win-probability fit")
r_oreb <- 156 / 1172   # the walk's offensive-rebound share after a missed last free throw

games_of <- function(lg) {
  sch <- if (lg == "il") "basketball_test.final_schedule_mv" else "euroleague.final_schedule"
  g <- q(sprintf("SELECT game_id, game_year FROM %s WHERE is_home AND has_won IS NOT NULL ORDER BY game_id", sch))
  if (length(seasons)) g <- g[g$game_year %in% seasons, ]
  lim <- as.integer(Sys.getenv("RATING_GAME_LIMIT", "0"))   # smoke runs only
  if (lim > 0) g <- head(g, lim)
  g
}

fit_league <- function(lg) {
  g <- games_of(lg)
  t0 <- Sys.time()
  d <- do.call(rbind, lapply(g$game_id, function(id) {
    r <- q(sprintf("SELECT * FROM %s.player_rating_trips($1::text, $2::int4)", schema), list(lg, id))
    if (nrow(r)) cbind(game_id = id, r) else NULL
  }))
  cat(sprintf("%s: %d games, %d rows (%.0fs)\n", lg, nrow(g), nrow(d), as.numeric(difftime(Sys.time(), t0, units = "secs"))))
  ft <- d[d$kind == "freeThrow" & !is.na(d$trip_id), ]
  rate <- function(cl) { v <- ft$made[ft$ft_class == cl]; c(p = mean(v), n = length(v)) }
  rt <- sapply(c("first", "last", "and1", "special", "tech"), rate)
  print(round(rt, 3))
  p_first <- rt["p", "first"]; p_last <- rt["p", "last"]
  r_last <- p_last * (1 - 2 * b) + (1 - p_last) * (b * (2 * r_oreb - 1) - b)
  r_two <- p_first + r_last

  # team fouls, Q1-Q4
  f <- d[d$kind == "foul" & d$counts_as_team_foul & d$per <= 4, ]
  f$tleft <- f$t - 600 * (4 - f$per)
  f <- f[f$tleft >= 0 & f$tleft <= 600, ]
  f <- f[order(f$game_id, f$foul_team_id, f$per, f$team_fouls_before, f$action_id), ]
  ntp <- length(g$game_id) * 2 * 4
  rate_min <- as.numeric(table(factor(pmin(floor(f$tleft / 60), 9), levels = 0:9))) / (ntp * 60)
  nd <- f[f$defensive & !f$shot_recorded, ]
  s <- mean(nd$awards_trip[nd$team_fouls_before <= 3]); qb <- mean(nd$awards_trip[nd$team_fouls_before >= 4])
  e <- (1 - s / qb) * r_two
  f$pool <- ifelse(f$defensive & !f$shot_recorded & f$awards_trip & f$team_fouls_before >= 4, e, 0)
  m <- mean(f$pool[f$team_fouls_before >= 4])
  grp <- paste(f$game_id, f$foul_team_id, f$per)
  f$fut <- ave(f$pool, grp, FUN = function(v) rev(cumsum(rev(v))) - v)
  mu_of <- function(t) vapply(t, function(x) { k <- floor(x / 60)
    sum(rate_min[seq_len(min(k, 10))] * 60) + (x - k * 60) * rate_min[min(k + 1, 10)] }, numeric(1))
  Bp <- function(c, t) { k <- 4 - pmin(c, 4); mu <- mu_of(t)
    m * mapply(function(mu, k) if (k == 0) mu else sum(pmax(0:60 - k, 0) * dpois(0:60, mu)), mu, k) }
  X <- Bp(f$team_fouls_before + 1, f$tleft)
  scale <- sum(X * f$fut) / sum(X^2)
  pre <- f$team_fouls_before <= 3
  c_bonus <- mean(scale * (Bp(f$team_fouls_before[pre] + 1, f$tleft[pre]) - Bp(f$team_fouls_before[pre], f$tleft[pre])))
  out <- data.frame(league = lg, p_first = p_first, p_last = p_last, p_and1 = rt["p", "and1"],
                    p_special = rt["p", "special"], p_tech = rt["p", "tech"], c_bonus = c_bonus,
                    foul_rate = mean(rate_min) * 60, bonus_extra = m, scale = scale,
                    n_trips = length(unique(paste(ft$game_id, ft$trip_id))), n_fouls = nrow(f),
                    seasons = paste(sort(unique(g$game_year)), collapse = ","))
  cat(sprintf("  R two-shot %.3f, s %.3f, qb %.3f, e %.3f, m %.3f, rate %.2f/min, scale %.3f, c_bonus %.3f\n",
              r_two, s, qb, e, m, mean(rate_min) * 60, scale, c_bonus))
  out
}

fits <- do.call(rbind, lapply(leagues, fit_league))
print(fits, row.names = FALSE)
# a class with no free throws gives NaN, which Postgres stores and which then
# makes every rating of that class NaN: refuse it
num <- c("p_first", "p_last", "p_and1", "p_special", "p_tech", "c_bonus", "foul_rate", "bonus_extra", "scale")
bad <- vapply(num, function(v) any(!is.finite(fits[[v]])), logical(1))
if (any(bad)) stop("non-finite constants: ", paste(num[bad], collapse = ", "))

# The check season: fitted on 2025-26 alone, the Israeli fit reproduces the
# make rates counted straight from that season's player_rating_trips() rows
# (2026-12-26: and1 916, first 3658, last 3539, tech 192 free throws). The
# study's own numbers (and-one 0.669) grouped free throws by clock, not by the
# feed's link, and are not a reference.
if (identical(seasons, 2026L) && "il" %in% leagues) {
  ref <- c(p_first = 0.7023, p_last = 0.7525, p_and1 = 0.6878, p_tech = 0.7604, c_bonus = 0.086)
  got <- unlist(fits[fits$league == "il", names(ref)])
  bad <- abs(got - ref) > 0.01
  if (any(bad)) stop("2025-26 check: ", paste(sprintf("%s %.3f vs %.3f", names(ref)[bad], got[bad], ref[bad]), collapse = "; "))
  cat("2025-26 check ok\n")
}

if (write_fit) {
  for (i in seq_len(nrow(fits))) {
    r <- fits[i, ]
    dbExecute(con, sprintf("INSERT INTO %s.player_rating_play_constants (league, p_first, p_last, p_and1, p_special, p_tech,
        c_bonus, foul_rate, bonus_extra, scale, n_trips, n_fouls, seasons, fitted_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, now())
      ON CONFLICT (league) DO UPDATE SET p_first = EXCLUDED.p_first, p_last = EXCLUDED.p_last, p_and1 = EXCLUDED.p_and1,
        p_special = EXCLUDED.p_special, p_tech = EXCLUDED.p_tech, c_bonus = EXCLUDED.c_bonus, foul_rate = EXCLUDED.foul_rate,
        bonus_extra = EXCLUDED.bonus_extra, scale = EXCLUDED.scale, n_trips = EXCLUDED.n_trips, n_fouls = EXCLUDED.n_fouls,
        seasons = EXCLUDED.seasons, fitted_at = now()", schema),
      params = unname(as.list(r[1, c("league", "p_first", "p_last", "p_and1", "p_special", "p_tech", "c_bonus",
                                    "foul_rate", "bonus_extra", "scale", "n_trips", "n_fouls", "seasons")])))
  }
  cat(sprintf("wrote %d rows to %s.player_rating_play_constants\n", nrow(fits), schema))
  # new constants change every game's rating counts: re-rate them all
  if (schema == "basketball_test" && !"--no-rating-refresh" %in% args) {
    source("scripts/lib/refresh_player_ratings.R")
    refresh_player_ratings(con)
  }
}
