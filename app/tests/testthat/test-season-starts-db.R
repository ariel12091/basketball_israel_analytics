library(testthat)

# basketball_test.season_starts is the date each Israeli season starts (its
# first regular-season game): every Israeli season table is built from it, and
# the web's default window and season-table check read a copy of it,
# web/src/data/seasonStarts.json, written by scripts/sync_catalogues.R after
# each ETL. If the copy drifts, the web's default pages take the slow filtered
# path or, worse, answer a different window from the season tables (R10). This
# fails when the nightly sync stopped landing.

skip_if_not(Sys.getenv("RUN_DB_TESTS", "0") == "1")
skip_if_not_installed("DBI")
skip_if_not_installed("RPostgres")
skip_if_not_installed("jsonlite")

pg_env <- c("PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASS")
missing_env <- pg_env[!nzchar(Sys.getenv(pg_env))]
if (length(missing_env)) {
  skip(paste("Missing DB env:", paste(missing_env, collapse = ", ")))
}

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

test_that("the web's season starts equal basketball_test.season_starts", {
  db <- DBI::dbGetQuery(con, "SELECT game_year, start_date::text AS start_date
                                FROM basketball_test.season_starts ORDER BY game_year",
                        immediate = TRUE)
  web <- jsonlite::read_json(testthat::test_path("..", "..", "..", "web", "src", "data", "seasonStarts.json"))
  expect_gt(nrow(db), 0)
  expect_identical(stats::setNames(as.list(db$start_date), db$game_year), web)
})

