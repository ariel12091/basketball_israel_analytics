library(testthat)

# EuroLeague and EuroCup team floor time is stored once, in
# team_four_factors_by_game.floor_seconds (docs/shared_definitions.md,
# "Minutes"; migration 070). A load or correction that rewrites the lineup rows
# without the team table would leave it stale: this compares the two, and the
# readers that sum it.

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
  sslmode = Sys.getenv("PG_SSLMODE", unset = "require")
)
on.exit(DBI::dbDisconnect(con), add = TRUE)
q <- function(sql, ...) DBI::dbGetQuery(con, sprintf(sql, ...), immediate = TRUE)

test_that("stored floor time equals the lineup rows, for every game and starters split", {
  for (season in db_test_euro_seasons()) {
    d <- q("
      WITH l AS (
        SELECT game_id, team_id, own_starters, opp_starters, sum(seconds) AS s
          FROM euroleague.lineup_totals_by_game
         WHERE type_lineup = 'offense' AND game_year = %d GROUP BY 1, 2, 3, 4),
      f AS (
        SELECT game_id, team_id, own_starters, opp_starters, floor_seconds AS s
          FROM euroleague.team_four_factors_by_game WHERE game_year = %d)
      SELECT count(*)::int AS n,
             count(*) FILTER (WHERE coalesce(f.s, 0) <> coalesce(l.s, 0))::int AS wrong
        FROM f FULL JOIN l USING (game_id, team_id, own_starters, opp_starters)", season, season)
    expect_gt(d$n, 0)
    expect_equal(d$wrong, 0L, label = paste("rows that differ in", season))
  }
})

test_that("the Team Ratings readers return measured floor time", {
  for (season in db_test_euro_seasons()) for (comp in c("E", "U")) {
    d <- q("
      WITH l AS (
        SELECT team_id, sum(seconds) / 60.0 AS m FROM euroleague.lineup_totals_by_game
         WHERE type_lineup = 'offense' AND competition = '%s' AND game_year = %d GROUP BY 1)
      SELECT count(*)::int AS n, max(abs(p.minutes - l.m))::float8 AS pace_gap,
             max(abs(t.minutes - l.m))::float8 AS trad_gap,
             count(*) FILTER (WHERE p.minutes IS NULL OR t.minutes IS NULL)::int AS missing
        FROM l
        LEFT JOIN euroleague.get_team_minutes_pergame('%s', %d) p USING (team_id)
        LEFT JOIN euroleague.get_team_traditional_pergame('%s', %d) t USING (team_id)",
      comp, season, comp, season, comp, season)
    expect_gt(d$n, 0)
    expect_equal(d$missing, 0L)
    expect_lte(d$pace_gap, 0.00051)
    expect_lte(d$trad_gap, 0.0501)
  }
})
