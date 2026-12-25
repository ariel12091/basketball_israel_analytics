# Add basketball_test.shot_zones.is_late_clock
# (sql/migrations/2026-12-25_shot_zones_late_clock.sql) and fill it for the 2026-27 games already loaded, from basket.co.il's archive
# (the source the ETL reads first, etl/pbp_source_fallback.R).
#
# Dry run by default: fetch, one transaction, the checks, then ROLLBACK. Set
# CONFIRM_SHOT_LATE_CLOCK=1 to COMMIT. An existing table gains a column, so
# app_readonly's read access is unchanged and no security re-apply is needed.
#
# Checks: the columns; the ETL's own write (etl/shot_late_clock.R) inserts,
# replaces and clears a game without touching a corner flag; the corner flags
# are the same before and after the fill; every flagged
# shot matches a shot in the database, and in each game that carries the flag
# at least 95% of the database's shots get a row.

confirm_apply <- identical(Sys.getenv("CONFIRM_SHOT_LATE_CLOCK", "0"), "1")
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
source("etl/shot_late_clock.R")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))

# 1. The loaded 2026-27 games and their shots in the database.
games <- dbGetQuery(con, "SELECT DISTINCT f.game_id FROM basketball_test.final_schedule_mv f
  JOIN basketball_test.etl_processed_games e USING (game_id)
  WHERE f.game_year = 2027 ORDER BY 1")$game_id
message(sprintf("%d loaded 2026-27 games", length(games)))

# 2. The flag from basket.co.il's archive, the frame clean_actions() would see.
fetched <- lapply(games, function(gid) {
  j <- tryCatch(suppressWarnings(jsonlite::read_json(
    sprintf("https://basket.co.il/livestats/data/game-%d.json", gid), simplifyVector = TRUE)),
    error = function(e) NULL)
  Sys.sleep(0.3)
  if (is.null(j)) return(list(game_id = gid, status = "fetch failed", rows = late_clock_rows(data.frame())))
  a <- j$actions$actions
  if (!"lastSeconds" %in% names(a$parameters)) {
    return(list(game_id = gid, status = "no flag", rows = late_clock_rows(data.frame())))
  }
  frame <- data.frame(game_id = gid, id = a$id, type = a$type,
                      parameters_last_seconds = a$parameters$lastSeconds)
  list(game_id = gid, status = "flag", rows = late_clock_rows(frame))
})
status <- vapply(fetched, `[[`, "", "status")
print(table(status))
if (any(status == "fetch failed")) {
  stop("fetch failed for game(s) ", paste(games[status == "fetch failed"], collapse = ", "))
}
rows <- do.call(rbind, lapply(fetched, `[[`, "rows"))
flag_games <- games[status == "flag"]

# 3. Match against the database's shots, by id. basket.co.il edited some
# archives after we loaded them (games 448 and 457: shots renumbered, clocks
# moved, shots added and removed), so their flags cannot be placed on our rows.
# A game where under 95% of the database's shots match by id gets no rows
# ("not known"); a reload of the game (etl-full.yml, game_ids=) would bring
# both its plays and its flags from the current archive.
db_shots <- dbGetQuery(con, sprintf("SELECT DISTINCT game_id, id FROM basketball_test.df_pts_poss_lineups_longer_mv
  WHERE type = 'shot' AND game_id IN (%s)", paste(flag_games, collapse = ",")))
key <- function(d) paste(d$game_id, d$id)
matched <- key(rows) %in% key(db_shots)
cover <- tapply(key(db_shots) %in% key(rows), db_shots$game_id, mean)
skip <- as.integer(names(cover)[cover < 0.95])
message(sprintf("flagged games %d | feed shots %d, matched by id %d", length(flag_games), nrow(rows), sum(matched)))
if (length(skip)) {
  message(sprintf("left without rows (archive edited after our load): game(s) %s, %s of shots matched",
                  paste(skip, collapse = ", "), paste(sprintf("%.0f%%", 100 * cover[as.character(skip)]), collapse = ", ")))
}
rows <- rows[matched & !rows$game_id %in% skip, ]
flag_games <- setdiff(flag_games, skip)
cover <- cover[as.character(flag_games)]
message(sprintf("writing %d shots in %d games, late %d (%.1f%%) | database shots with a row per game: lowest %.1f%%",
                nrow(rows), length(flag_games), sum(rows$is_late_clock), 100 * mean(rows$is_late_clock), 100 * min(cover)))

invisible(dbExecute(con, "BEGIN"))
ok <- FALSE
tryCatch({
  corners <- function() dbGetQuery(con, "SELECT count(*) AS n, count(*) FILTER (WHERE is_corner3) AS c,
    sum(hashtext(game_id || ':' || id || ':' || is_corner3::text)::numeric) AS h
    FROM basketball_test.shot_zones WHERE is_corner3 IS NOT NULL")
  before <- corners()
  sql <- paste(readLines("sql/migrations/2026-12-25_shot_zones_late_clock.sql", warn = FALSE), collapse = "\n")
  dbExecute(con, sql, immediate = TRUE)
  cols <- dbGetQuery(con, "SELECT column_name, is_nullable FROM information_schema.columns
    WHERE table_schema = 'basketball_test' AND table_name = 'shot_zones'
    ORDER BY ordinal_position")
  stopifnot(identical(cols$column_name, c("game_id", "id", "is_corner3", "is_late_clock")),
            all(cols$is_nullable[3:4] == "YES"))

  # The ETL's write, on a game id no real game uses: insert, replace, clear,
  # while a corner flag on the same game stays.
  dbExecute(con, "INSERT INTO basketball_test.shot_zones (game_id, id, is_corner3) VALUES (-470, 1, true)")
  fake <- data.frame(game_id = -470L, id = c(1L, 2L), is_late_clock = c(TRUE, FALSE))
  fake_rows <- function() dbGetQuery(con, "SELECT id, is_corner3, is_late_clock
    FROM basketball_test.shot_zones WHERE game_id = -470 ORDER BY id")
  stopifnot(write_late_clock_flags(con, "basketball_test", -470L, fake) == 2L)
  f <- fake_rows()
  stopifnot(nrow(f) == 2, isTRUE(f$is_corner3[1]), is.na(f$is_corner3[2]),
            identical(f$is_late_clock, c(TRUE, FALSE)))
  stopifnot(write_late_clock_flags(con, "basketball_test", -470L, fake[2, ]) == 1L)
  f <- fake_rows()
  stopifnot(nrow(f) == 2, is.na(f$is_late_clock[1]), isTRUE(f$is_corner3[1]))
  write_late_clock_flags(con, "basketball_test", -470L, fake[0, ])
  f <- fake_rows()
  stopifnot(nrow(f) == 1, f$id == 1, isTRUE(f$is_corner3), is.na(f$is_late_clock))
  dbExecute(con, "DELETE FROM basketball_test.shot_zones WHERE game_id = -470")

  # The fill, then its checks.
  stopifnot(min(cover) >= 0.95)
  written <- write_late_clock_flags(con, "basketball_test", flag_games, rows)
  got <- dbGetQuery(con, "SELECT count(*) AS n, count(DISTINCT game_id) AS games,
    avg(is_late_clock::int) AS late FROM basketball_test.shot_zones WHERE is_late_clock IS NOT NULL")
  stopifnot(got$n == nrow(rows), got$games == length(flag_games))
  stopifnot(identical(corners(), before))
  message(sprintf("filled %d shots in %d games (late %.1f%%)", written, got$games, 100 * got$late))
  message("checks passed: columns, ETL write, fill, corner flags unchanged")
  ok <- TRUE
}, error = function(e) message("FAILED: ", conditionMessage(e)))

if (ok && confirm_apply) {
  dbExecute(con, "COMMIT")
  message("COMMITTED.")
} else {
  dbExecute(con, "ROLLBACK")
  message(if (ok) "Dry run: rolled back. Set CONFIRM_SHOT_LATE_CLOCK=1 to commit." else "Rolled back.")
}
