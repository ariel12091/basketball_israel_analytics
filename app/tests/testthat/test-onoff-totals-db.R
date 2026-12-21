library(testthat)

# player_onoff_totals_by_game holds each player's On/Off counts per game without
# the starters split, for both leagues. The filtered On/Off readers sum it unless
# a starters filter is set; then they sum player_four_factors_by_game. The two
# must be the same numbers. "At least 0 starters" keeps every row and takes the
# detailed path, so a reader must return one table for it and for no filter.

skip_if_not(identical(Sys.getenv("RUN_DB_TESTS"), "1"), "RUN_DB_TESTS not enabled")
pg_env <- c("PG_HOST", "PG_DB", "PG_USER", "PG_PASS")
skip_if_not(all(nzchar(Sys.getenv(pg_env))), "no database configured")

con <- db_test_connect(RPostgres::Postgres(), host = Sys.getenv("PG_HOST"),
  port = 5432L, dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = Sys.getenv("PG_SSLMODE", "require"),
  bigint = "numeric")
on.exit(DBI::dbDisconnect(con), add = TRUE)

expect_same_rows <- function(a, b, label) {
  n <- DBI::dbGetQuery(con, sprintf("SELECT (SELECT count(*) FROM (%1$s) z)::int AS n_rows,
    (SELECT count(*) FROM ((%1$s) EXCEPT ALL (%2$s)) x)::int + (SELECT count(*) FROM ((%2$s) EXCEPT ALL (%1$s)) y)::int AS n_diff", a, b))
  expect_gt(n$n_rows, 0, label = paste(label, "rows"))
  expect_equal(n$n_diff, 0L, info = label)
}

keys <- c("player_id", "team_id", "game_id", "game_year", "is_on_key", "type_lineup")
seasons <- list(basketball_test = db_test_seasons(), euroleague = db_test_euro_seasons())

test_that("the stored totals equal the starters split added up", {
  for (schema in names(seasons)) {
    cols <- setdiff(DBI::dbListFields(con, DBI::Id(schema = schema, table = "player_onoff_totals_by_game")), keys)
    for (gy in seasons[[schema]]) {
      k <- paste(keys, collapse = ", ")
      expect_same_rows(
        sprintf("SELECT %s, %s FROM %s.player_onoff_totals_by_game WHERE game_year = %d", k, paste(cols, collapse = ", "), schema, gy),
        sprintf("SELECT %s, %s FROM %s.player_four_factors_by_game WHERE game_year = %d GROUP BY %s", k, paste(sprintf("sum(%s)", cols), collapse = ", "), schema, gy, k),
        paste(schema, gy))
    }
  }
})

test_that("both readers return one table from the totals and from the starters split", {
  il <- function(gy) list(
    onoff_compute = sprintf("p_start_date := '%d-09-01', p_end_date := '%d-07-01', p_team_ids := NULL, p_min_all := 0, p_min_on := 0, p_min_net := -1000000000, p_game_year := '%d'", gy - 1L, gy, gy),
    four_factors_dashboard_compute = sprintf("p_game_year := %d", gy))
  el <- function(gy, comp) { a <- sprintf("p_competition := '%s', p_game_year := %d", comp, gy); list(onoff_compute = a, four_factors_dashboard_compute = a) }
  cases <- c(lapply(seasons$basketball_test, function(gy) c(schema = "basketball_test", il(gy))),
    unlist(lapply(seasons$euroleague, function(gy) lapply(c("E", "U"), function(comp) c(schema = "euroleague", el(gy, comp)))), recursive = FALSE))
  for (case in cases) for (fn in c("onoff_compute", "four_factors_dashboard_compute")) for (filter in c("", ", p_home_away := 'home'", ", p_last_n_games := 5")) {
    sql <- sprintf("SELECT * FROM %s.%s(%s%s%%s)", case$schema, fn, case[[fn]], filter)
    expect_same_rows(sprintf(sql, ""), sprintf(sql, ", p_num_starters_off_min := 0"), paste(case$schema, case[[fn]], fn, filter))
  }
})
