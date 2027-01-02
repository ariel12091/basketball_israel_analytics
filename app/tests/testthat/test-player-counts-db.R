library(testthat)

# Player counts from plays (docs/shared_definitions.md): the stored per-game
# counts against the plays and the box rows they describe, both leagues, for
# the newest games in scope.

skip_if_not(identical(Sys.getenv("RUN_DB_TESTS"), "1"))
pg_env <- c("PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASS")
missing_env <- pg_env[!nzchar(Sys.getenv(pg_env))]
if (length(missing_env)) skip(paste("Missing DB env:", paste(missing_env, collapse = ", ")))

con <- db_test_connect(RPostgres::Postgres(), host = Sys.getenv("PG_HOST"), port = as.integer(Sys.getenv("PG_PORT")),
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"),
  sslmode = Sys.getenv("PG_SSLMODE", unset = "require"), bigint = "numeric")
on.exit(DBI::dbDisconnect(con), add = TRUE)
q <- function(sql, params = NULL) DBI::dbGetQuery(con, sql, params = params)

test_that("every loaded Israeli game has counts whose +/- adds up to the plays' margin", {
  d <- q(sprintf("WITH g AS (SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home AND has_won IS NOT NULL AND game_year IN (%s)
                    AND game_id IN (SELECT game_id FROM basketball_test.player_stats_actions_by_game) ORDER BY game_date DESC, game_id DESC LIMIT 20),
     m AS (SELECT game_id, team_id, sum(CASE type_lineup WHEN 'offense' THEN team_score ELSE -team_score END) AS m
             FROM basketball_test.df_pts_poss_lineups_longer_mv WHERE type_lineup IN ('offense','defense') AND game_id IN (SELECT game_id FROM g) GROUP BY 1, 2),
     c AS (SELECT game_id, team_id, sum(plus_minus) AS s, count(*) FILTER (WHERE is_starter) AS st
             FROM basketball_test.player_game_counts WHERE game_id IN (SELECT game_id FROM g) GROUP BY 1, 2)
     SELECT m.*, c.s, c.st FROM m LEFT JOIN c USING (game_id, team_id)", paste(db_test_seasons(), collapse = ",")))
  expect_gt(nrow(d), 0)
  # 178 and 62452: the feed's lineups do not hold five players throughout
  d <- d[!d$game_id %in% c(178, 62452), ]
  expect_identical(d$game_id[is.na(d$s) | d$s != 5 * d$m], numeric(0))
  expect_true(all(d$st <= 5))
})

readers <- list(
  il = list(seasons = db_test_seasons(), std = "basketball_test.get_player_traditional_from_games($1::int4, p_max_margin => 5, p_margin_status => 'all', p_max_time_remaining => 300)",
            cus = "basketball_test.get_player_traditional_custom_clutch($1::int4, p_max_margin => 5, p_margin_status => 'all', p_max_time_remaining => 300)"),
  euro = list(seasons = db_test_euro_seasons(), std = "euroleague.get_player_traditional_standard_clutch('E', $1::int4)",
              cus = "euroleague.get_player_traditional_custom_clutch('E', $1::int4, p_max_margin => 5, p_margin_status => 'all', p_max_time_remaining => 300)"))
for (lg in names(readers)) for (gy in readers[[lg]]$seasons) {
  test_that(sprintf("stored and action-level clutch counts agree (%s %d)", lg, gy), {
    cols <- c("ts_att", "pf", "fd", "tov_live", "fgm_ast")
    a <- q(paste("SELECT * FROM", readers[[lg]]$std), list(gy)); b <- q(paste("SELECT * FROM", readers[[lg]]$cus), list(gy))
    m <- merge(a[c("team_id", "player_id", cols)], b[c("team_id", "player_id", cols)], by = c("team_id", "player_id"))
    expect_gt(nrow(m), 0)
    for (k in cols) expect_identical(m[[paste0(k, ".x")]], m[[paste0(k, ".y")]], label = k)
    expect_true(all(is.na(a$plus_minus)) && all(is.na(b$starts)))
  })
}
