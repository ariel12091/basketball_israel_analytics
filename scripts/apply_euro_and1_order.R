# Apply sql/migrations/2027-01-01_euro_and1_order.sql and the matching
# sql/functions/player_rating_plays.sql (EuroLeague and-ones and foul pairs in
# Player WPA and True PIR), then re-rate every EuroLeague and EuroCup game.
#
#   Rscript scripts/apply_euro_and1_order.R            prints what it would do
#   CONFIRM_EURO_AND1=1 Rscript scripts/apply_euro_and1_order.R   applies
#
# Before committing it checks, on a few games read before and after: no Israeli
# credit changes, and the two EuroLeague walks still agree and add up to the
# result. Israeli games are not re-rated. CREATE OR REPLACE keeps the grants.
# Rollback: the previous definitions are in 2026-12-10_player_wpa.sql (view),
# 2026-12-24_win_prob_steal.sql (player_wpa_plays) and git (player_rating_plays);
# restore them and run refresh_player_ratings(con, "euro") again.
# Connects as the ETL role on port 5432 (etl/.Renviron).
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
source("scripts/lib/refresh_player_ratings.R")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
files <- c("sql/migrations/2027-01-01_euro_and1_order.sql", "sql/functions/player_rating_plays.sql")
il <- q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home AND has_won IS NOT NULL
         ORDER BY game_date DESC, game_id DESC LIMIT 5")$game_id
eu <- q("SELECT s.game_id, s.home_team_id, s.home_points > s.away_points AS won FROM euroleague.schedule s
         WHERE s.home_points IS NOT NULL ORDER BY s.game_id DESC LIMIT 5")
walk <- function(fn, lg, g) q(sprintf("SELECT * FROM basketball_test.%s($1::text, $2::int4)", fn), list(lg, as.integer(g)))
il_rows <- function() lapply(il, function(g) list(walk("player_rating_plays", "il", g), walk("player_wpa_plays", "il", g)))
cat(sprintf("Files: %s\nRe-rates %s EuroLeague and EuroCup games\n", paste(files, collapse = ", "),
            q("SELECT count(DISTINCT game_id) AS n FROM euroleague.player_traditional_by_game")$n))
if (Sys.getenv("CONFIRM_EURO_AND1") != "1") {
  cat("Dry run: nothing changed. Set CONFIRM_EURO_AND1=1 to apply.\n")
} else {
  before <- il_rows()
  x("BEGIN")
  ok <- tryCatch({
    x("SET LOCAL lock_timeout = '10s'")
    for (f in files) x(paste(readLines(f, warn = FALSE), collapse = "\n"))
    stopifnot("an Israeli credit changed" = isTRUE(all.equal(before, il_rows(), tolerance = 1e-12)))
    for (i in seq_len(nrow(eu))) {
      r <- walk("player_rating_plays", "euro", eu$game_id[i]); w <- walk("player_wpa_plays", "euro", eu$game_id[i])
      home <- w$team_id == eu$home_team_id[i]; res <- eu$won[i] - 0.5
      p <- w[w$line == "player" & !startsWith(w$kind, "opponent "), ]
      m <- match(paste(p$action_id, p$player_id, p$kind), paste(r$action_id, r$player_id, r$kind))
      stopifnot("WPA does not add up to the result" = abs(sum(w$wpa[home]) - res) < 1e-9 && abs(sum(w$wpa[!home]) + res) < 1e-9,
                "the two walks differ" = !anyNA(m) && max(abs(r$wpa[m] - p$wpa), 0) < 1e-12)
    }
    x("COMMIT"); TRUE
  }, error = function(e) { x("ROLLBACK"); stop(e) })
  cat("Definitions applied and checked\n")
  refresh_player_ratings(con, "euro")
}
dbDisconnect(con)
