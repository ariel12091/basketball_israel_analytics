library(testthat)

# Player rating (docs/shared_definitions.md, "Value", "Leverage value", "PIR";
# design docs/superpowers/specs/2026-12-25-player-rating-design.md).
# player_rating_plays() must walk exactly as player_wpa_plays() does: the same
# credit rows without the five-way defensive share. Reads the newest
# RATING_NIGHTLY_GAMES games of each league (default 5).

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
n_games <- as.integer(Sys.getenv("RATING_NIGHTLY_GAMES", "5"))

rating_games <- function(lg) {
  if (lg == "il") {
    q(sprintf("SELECT game_id FROM basketball_test.final_schedule_mv
               WHERE is_home AND has_won IS NOT NULL AND game_year IN (%s)
               ORDER BY game_date DESC, game_id DESC LIMIT %d", paste(db_test_seasons(), collapse = ","), n_games))$game_id
  } else {
    q(sprintf("SELECT game_id FROM euroleague.final_schedule
               WHERE is_home AND has_won IS NOT NULL AND game_year IN (%s)
               ORDER BY game_date DESC, game_id DESC LIMIT %d", paste(db_test_euro_seasons(), collapse = ","), n_games))$game_id
  }
}
key <- function(d) paste(d$action_id, d$player_id, d$kind)

for (lg in c("il", "euro")) {
  test_that(sprintf("player_rating_plays walks as player_wpa_plays does (%s)", lg), {
    for (g in rating_games(lg)) {
      r <- q("SELECT action_id, player_id, kind, val, lev, wpa FROM basketball_test.player_rating_plays($1::text, $2::int4)", list(lg, g))
      w <- q("SELECT action_id, player_id, kind, wpa FROM basketball_test.player_wpa_plays($1::text, $2::int4)
               WHERE line = 'player' AND kind NOT LIKE 'opponent %'", list(lg, g))
      m <- match(key(w), key(r))
      expect_equal(sum(is.na(m)), 0, info = sprintf("game %s: WPA credit rows missing from the rating walk", g))
      expect_lt(max(abs(r$wpa[m[!is.na(m)]] - w$wpa[!is.na(m)]), 0), 1e-12)
      extra <- setdiff(seq_len(nrow(r)), m)
      expect_equal(sum(abs(r$wpa[extra]) >= 1e-12), 0, info = sprintf("game %s: rating rows WPA does not have", g))
      expect_true(all(is.finite(r$val) & is.finite(r$lev) & r$lev > 0), info = sprintf("game %s", g))
    }
  })
}

# The per-game table equals its action rows for every rating count, and keeps
# every credit of the walk (Israeli; EuroLeague below once migrated).
RATING_COLS <- c("pf", "fd", "blka", "used_poss", "val_raw", "lev_raw", "lev_abs_w", "val_abs")
test_that("player_traditional_by_game equals its action rows and keeps every credit (il)", {
  for (g in rating_games("il")) {
    t <- q(sprintf("SELECT team_id, player_id, %s FROM basketball_test.player_traditional_by_game WHERE game_id = $1",
                   paste(sprintf("sum(%s)::float8 AS %s", RATING_COLS, RATING_COLS), collapse = ", ")) |>
             sub(pattern = "WHERE game_id = \\$1", replacement = "WHERE game_id = $1 GROUP BY team_id, player_id"), list(g))
    a <- q(sprintf("SELECT team_id, action_player_id AS player_id, %s FROM basketball_test.player_stats_actions_by_game
                    WHERE game_id = $1 AND action_player_id > 0 GROUP BY team_id, action_player_id",
                   paste(sprintf("sum(%s)::float8 AS %s", RATING_COLS, RATING_COLS), collapse = ", ")), list(g))
    m <- merge(t, a, by = c("team_id", "player_id"), all = TRUE, suffixes = c(".t", ".a"))
    m[is.na(m)] <- 0
    for (k in RATING_COLS)
      expect_lt(max(abs(m[[paste0(k, ".t")]] - m[[paste0(k, ".a")]])), 1e-9, label = sprintf("game %s %s", g, k))
    walk <- q("SELECT coalesce(sum(val), 0) AS v FROM basketball_test.player_rating_plays('il', $1::int4)", list(g))$v
    expect_lt(abs(sum(t$val_raw) - walk), 1e-9, label = sprintf("game %s credit kept", g))
  }
})
