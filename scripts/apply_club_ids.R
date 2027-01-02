# Apply sql/migrations/2027-01-02_season_teams_club_id.sql.
#
#   Rscript scripts/apply_club_ids.R                    # dry run, rolls back
#   CONFIRM_CLUB_IDS=1 Rscript scripts/apply_club_ids.R
#
# Gates before COMMIT: every 2024-25 team has a club_id and no other season
# does; a club has one row per season; the same club keeps its primary colour
# (entered per season by hand, so a wrong link shows as a clash); app_readonly
# can read the column; nothing else in the table changed.

confirm_apply <- identical(Sys.getenv("CONFIRM_CLUB_IDS", "0"), "1")
readRenviron(Sys.getenv("ETL_RENVIRON", "etl/.Renviron"))
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
q <- function(sql) dbGetQuery(con, sql)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
none <- function(sql, what) {
  bad <- q(sql)
  if (nrow(bad)) { print(bad); stop(what) }
  cat("ok:", what, "-- none\n")
}
old <- "SELECT game_year, team_id, team_name, logo_url, primary_color, secondary_color
        FROM basketball_test.season_teams ORDER BY 1, 2"
club <- "COALESCE(club_id, team_id)"

cat("mode:", if (confirm_apply) "APPLY (commits)" else "DRY RUN (rolls back)", "\n")
before <- q(old)
x("BEGIN")
ok <- FALSE
tryCatch({
  x("SET LOCAL lock_timeout = '5s'")
  x(paste(readLines("sql/migrations/2027-01-02_season_teams_club_id.sql", encoding = "UTF-8"), collapse = "\n"))
  none("SELECT game_year, team_id, team_name, club_id FROM basketball_test.season_teams
        WHERE (game_year = 2025) <> (club_id IS NOT NULL)", "seasons with a wrong club_id state")
  none(sprintf("SELECT game_year, %s AS club, count(*) FROM basketball_test.season_teams
        GROUP BY 1, 2 HAVING count(*) > 1", club), "clubs twice in a season")
  none(sprintf("SELECT %s AS club, string_agg(game_year || ' ' || team_name || ' ' || primary_color, ', ')
        FROM basketball_test.season_teams GROUP BY 1
        HAVING count(DISTINCT primary_color) > 1", club), "clubs whose colour changes")
  if (!identical(before, q(old))) stop("another column changed")
  if (!q("SELECT has_column_privilege('app_readonly', 'basketball_test.season_teams', 'club_id', 'SELECT') AS r")$r)
    stop("app_readonly cannot read club_id")
  print(q(sprintf("SELECT %s AS club, string_agg(game_year || ': ' || team_name || ' (' || team_id || ')', '  |  ' ORDER BY game_year) AS seasons
        FROM basketball_test.season_teams GROUP BY 1 ORDER BY 1", club)), row.names = FALSE, right = FALSE)
  ok <- TRUE
}, error = function(e) cat("FAILED:", conditionMessage(e), "\n"))
if (ok && confirm_apply) {
  x("COMMIT")
  cat("committed; rows with club_id:", q("SELECT count(club_id) AS n FROM basketball_test.season_teams")$n, "\n")
} else {
  x("ROLLBACK")
  cat("rolled back\n")
}
dbDisconnect(con)
if (!ok) quit(status = 1)
