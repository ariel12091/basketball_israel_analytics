library(testthat)

# Player WPA (docs/shared_definitions.md, "Player WPA"): player_wpa_plays()
# credits each play's win-chance swing, player_wpa() sums it per player. Each
# team's credits must add up to its result minus 0.5, the sums must equal the
# plays, and the walk must agree with game_win_probability() where both price
# the same moment. The checks that price whole games read the newest
# WPA_NIGHTLY_GAMES games of each league nightly and every game weekly
# (DB_TEST_SCOPE=full); run the full scope by hand after changing the WPA SQL.

skip_if_not(identical(Sys.getenv("RUN_DB_TESTS"), "1"))
skip_if_not_installed("DBI")
skip_if_not_installed("RPostgres")

pg_env <- c("PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASS")
missing_env <- pg_env[!nzchar(Sys.getenv(pg_env))]
if (length(missing_env)) skip(paste("Missing DB env:", paste(missing_env, collapse = ", ")))

con <- db_test_connect(
  RPostgres::Postgres(),
  host = Sys.getenv("PG_HOST"),
  port = as.integer(Sys.getenv("PG_PORT")),
  dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"),
  sslmode = Sys.getenv("PG_SSLMODE", unset = "require"),
  bigint = "numeric"
)
on.exit(DBI::dbDisconnect(con), add = TRUE)
q <- function(sql, params = NULL) DBI::dbGetQuery(con, sql, params = params)

# Home team and result of each game in scope, per league, newest first.
wpa_games <- function(lg) {
  if (lg == "il") {
    seasons <- db_test_seasons()
    q(sprintf("SELECT game_id, game_date, team_id AS home_id, has_won AS home_won FROM basketball_test.final_schedule_mv
               WHERE is_home AND game_year IN (%s) ORDER BY game_date DESC, game_id DESC", paste(seasons, collapse = ",")))
  } else {
    seasons <- db_test_euro_seasons()
    q(sprintf("SELECT game_id, game_date, team_id AS home_id, has_won AS home_won FROM euroleague.final_schedule
               WHERE is_home AND game_year IN (%s) ORDER BY game_date DESC, game_id DESC", paste(seasons, collapse = ",")))
  }
}
# One game costs about a second, so a season read every night took 12 minutes
# and grew with it (2026-12-14). An old game changes only when SQL or data does.
WPA_NIGHTLY_GAMES <- 30L
plays <- function(lg, g) q("SELECT * FROM basketball_test.player_wpa_plays($1::text, $2::int4)", list(lg, g))
totals <- function(lg, g) q("SELECT * FROM basketball_test.player_wpa($1::text, $2::int4)", list(lg, g))

for (lg in c("il", "euro")) {
  gs <- wpa_games(lg)
  checked <- if (db_test_full_scope()) gs else head(gs, WPA_NIGHTLY_GAMES)
  # Two 2025-26 games whose play-by-play stops early: 184 in Q2 at 54-65
  # (official 59-70), 380 in Q3 at 74-66 (official 20-1).
  known_short <- if (lg == "il") c(184, 380) else numeric(0)
  roster <- if (lg == "il") "SELECT DISTINCT game_id, team_id, player_id FROM basketball_test.lineups_lookup"
            else "SELECT DISTINCT game_id, team_id, player_id::int AS player_id FROM euroleague.full_rosters"
  # Each game is priced once and both checks below read the result. In batches:
  # a whole EuroLeague season in one query passes the 30 s limit.
  credits <- do.call(rbind, lapply(split(checked$game_id, (seq_along(checked$game_id) - 1L) %/% 25L), function(ids)
    q(sprintf("WITH w AS MATERIALIZED (SELECT g AS game_id, p.* FROM unnest('{%s}'::int4[]) g
                 CROSS JOIN LATERAL basketball_test.player_wpa('%s', g) p)
               SELECT w.game_id, w.team_id, w.player_id, w.wpa, r.player_id IS NOT NULL AS on_roster
                 FROM w LEFT JOIN (%s) r USING (game_id, team_id, player_id)", paste(ids, collapse = ","), lg, roster))))

  test_that(paste(lg, "player_wpa sums to each team's result"), {
    skip_if(nrow(gs) == 0, "no games in scope")
    expect_gt(nrow(credits), 0)
    d <- merge(credits, checked, by = "game_id")
    home <- tapply(d$wpa * (d$team_id == d$home_id), d$game_id, sum)
    away <- tapply(d$wpa * (d$team_id != d$home_id), d$game_id, sum)
    won <- as.numeric(checked$home_won[match(names(home), checked$game_id)])
    off <- names(home)[abs(home - (won - 0.5)) > 1e-9 | abs(away - (0.5 - won)) > 1e-9]
    expect_equal(setdiff(as.numeric(off), known_short), numeric(0))
  })

  test_that(paste(lg, "player_wpa equals the sum of player_wpa_plays"), {
    skip_if(nrow(gs) == 0, "no games in scope")
    set.seed(11)
    for (g in sample(gs$game_id, min(5L, nrow(gs)))) {
      p <- plays(lg, g); t <- totals(lg, g)
      key <- function(d) paste(d$team_id, ifelse(is.na(d$player_id), "-", d$player_id), d$line)
      s <- tapply(p$wpa, key(p), sum)
      expect_equal(sort(names(s)), sort(key(t)))
      expect_lt(max(abs(s[key(t)] - t$wpa)), 1e-12)
    }
  })

  test_that(paste(lg, "player_wpa_plays agrees with game_win_probability at period starts"), {
    skip_if(nrow(gs) == 0, "no games in scope")
    # At a period's first possession both price the same score at the period's
    # full time. They can differ on one thing: the walk gives the ball to the
    # offence of the period's first play, the possession list to the team that
    # ends its first possession (a foul before it is the usual case, 1-7% of
    # starts on 2026-12-14). So a gap must vanish with the ball on the other
    # side, and stay rare. Tip-off is left out: it is priced with no ball (v3).
    set.seed(12)
    starts <- 0L; other_ball <- 0L
    for (i in sample(seq_len(nrow(gs)), min(20L, nrow(gs)))) {
      g <- gs$game_id[i]; p <- plays(lg, g); if (!nrow(p)) next
      w <- q("SELECT s.period, w.home_win_probability AS v,
                     basketball_test.win_prob_value(m, (s.home_score - s.away_score)::double precision,
                       CASE WHEN s.home_has_ball THEN -1 ELSE 1 END, s.after_steal, s.seconds_left::double precision,
                       basketball_test.win_prob_mu(m, $1::text, s.neutral, s.home_prior_net, s.home_prior_poss,
                         s.away_prior_net, s.away_prior_poss, s.home_prior_games, s.away_prior_games)) AS v_other
                FROM (SELECT DISTINCT ON (period) * FROM basketball_test.win_prob_states($1::text, ARRAY[$2::int4])
                       WHERE NOT is_final ORDER BY period, possession_no) s
                JOIN basketball_test.game_win_probability($1::text, $2::int4) w USING (possession_no)
               CROSS JOIN basketball_test.win_prob_model m
               WHERE m.active AND s.period > 1 ORDER BY s.period", list(lg, g))
      h <- p[p$team_id == gs$home_id[i], ]
      first <- tapply(p$seq, p$period, min)
      walk <- vapply(w$period, function(per) {
        s0 <- first[[as.character(per)]]
        0.5 + sum(h$wpa[h$seq < s0]) + sum(h$wpa[h$seq == s0 & h$line == "period_start"])
      }, numeric(1))
      gap <- abs(walk - w$v)
      expect_lt(max(pmin(gap, abs(walk - w$v_other))), 1e-9, label = paste(lg, g, "gap at a period start"))
      starts <- starts + length(gap); other_ball <- other_ball + sum(gap > 1e-9)
    }
    expect_lte(other_ball, 0.2 * starts)
  })

  test_that(paste(lg, "an assisted made shot gives the passer a third of its swing"), {
    skip_if(nrow(gs) == 0, "no games in scope")
    # The passer's credit is half the scorer's (1/3 against 2/3), the passer
    # is a teammate other than the scorer, and assists are found at all.
    set.seed(13)
    n <- 0L
    for (g in sample(gs$game_id, min(5L, nrow(gs)))) {
      p <- plays(lg, g); a <- p[p$kind == "assist", ]; n <- n + nrow(a)
      for (k in seq_len(nrow(a))) {
        s <- p[p$seq == a$seq[k] & p$line == "player" & grepl("^[23]pt made$", p$kind), ]
        expect_equal(nrow(s), 1L)
        expect_equal(s$team_id, a$team_id[k])
        expect_false(identical(s$player_id, a$player_id[k]))
        expect_lt(abs(a$wpa[k] - s$wpa / 2), 1e-12)
      }
    }
    expect_gt(n, 0L)
  })

  test_that(paste(lg, "player_wpa credits only players of the team credited"), {
    skip_if(nrow(gs) == 0, "no games in scope")
    # A steal or block paired with the wrong play lands under the other team,
    # and the zero-sum check cannot see it (2026-12-13: about 8% of EuroLeague blocks).
    named <- credits[!is.na(credits$player_id), ]
    expect_gt(nrow(named), 0)
    expect_equal(unique(named$game_id[!named$on_roster]), numeric(0))
  })
}

test_that("every EuroLeague foul code is one player_wpa knows", {
  # The provider renames codes between seasons (CMT -> CMT1/CMT2): an unknown
  # one passes through the view with its raw name and its free throws lose their foul.
  r <- q("SELECT DISTINCT type FROM euroleague.wpa_actions_v WHERE type LIKE 'CM%' OR type = 'OF'")
  expect_equal(r$type, character(0))
})
