# Check the Israeli PIR parts we count against basket.co.il's own box score
# (review minor M10, 2026-12-25). PIR's fouls (pf) and fouls drawn (fd) are
# counted from play-by-play; basket.co.il publishes both per player in the
# box score of the same archive file (boxscore -> players: f, f_drawn).
#
#   Rscript scripts/check_pir_parts_vs_box.R                 # the season's last 20 games
#   Rscript scripts/check_pir_parts_vs_box.R --games 401,427
#
# Read-only: it downloads the archive files and reads
# player_traditional_by_game as app_readonly (app/.Renviron, port 5432).
#
# For each player-game it compares three counts: ours (the table), the
# archive's plays (what we would count from the file as it is today) and the
# archive's box score. Only player-games whose points equal the box are judged:
# elsewhere basket.co.il edited the plays after we loaded the game, and the
# difference is that edit, not our counting. Exits 1 when ours differs from the
# box where the archive's own plays agree with it (a counting difference).
#
# First run, 96 games of 2026-27 and 2025-26: pf equal in 1,913 of 1,914 judged
# player-games, fd in 1,908; every difference was in games 401 and 427, where
# the archive's plays had been edited since our load (ours != plays, plays = box).

suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
args <- commandArgs(TRUE)
readRenviron("app/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
                 user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))

games <- if ("--games" %in% args) {
  as.integer(strsplit(args[which(args == "--games") + 1], ",", fixed = TRUE)[[1]])
} else {
  dbGetQuery(con, "SELECT game_id FROM basketball_test.schedule
                   WHERE game_year = (SELECT max(game_year) FROM basketball_test.player_traditional_by_game)
                     AND game_id IN (SELECT game_id FROM basketball_test.player_traditional_by_game)
                   ORDER BY game_date DESC, game_id DESC LIMIT 20")$game_id
}
stopifnot(length(games) > 0, !anyNA(games))

ours <- dbGetQuery(con, "SELECT game_id, player_id, pts, pf, fd FROM basketball_test.player_traditional_by_game
                         WHERE has_actor_stats AND game_id = ANY($1::int4[])",
                   params = list(paste0("{", paste(games, collapse = ","), "}")))

rows <- lapply(games, function(g) {
  f <- tempfile(fileext = ".json"); on.exit(unlink(f))
  ok <- tryCatch({
    utils::download.file(sprintf("https://basket.co.il/livestats/data/game-%d.json", g), f, quiet = TRUE, mode = "wb"); TRUE
  }, error = function(e) FALSE)
  if (!ok) { message("game ", g, ": archive not available"); return(NULL) }
  j <- suppressWarnings(jsonlite::read_json(f, simplifyVector = TRUE))
  Sys.sleep(0.3)
  bx <- rbind(j$boxscore$homeTeam$players, j$boxscore$awayTeam$players)
  a <- j$actions$actions
  cnt <- function(type) {
    v <- table(factor(a$playerId[a$type == type]))[as.character(bx$playerId)]
    v[is.na(v)] <- 0
    as.numeric(v)
  }
  data.frame(game_id = g, player_id = as.numeric(bx$playerId), box_pts = as.numeric(bx$points),
             box_pf = as.numeric(bx$f), box_fd = as.numeric(bx$f_drawn),
             play_pf = cnt("foul"), play_fd = cnt("foul-drawn"))
})
m <- merge(do.call(rbind, rows), ours, by = c("game_id", "player_id"), all.x = TRUE)
m <- m[!(is.na(m$pts) & m$box_pts == 0 & m$box_pf == 0 & m$box_fd == 0), ]  # did not play
for (k in c("pts", "pf", "fd")) m[[k]][is.na(m[[k]])] <- 0
s <- m[m$pts == m$box_pts, ]
cat(sprintf("%d games, %d player-games, %d judged (points equal to the box)\n",
            length(unique(m$game_id)), nrow(m), nrow(s)))
for (k in c("pf", "fd")) {
  cat(sprintf("%s: ours = box %d, ours = archive plays %d, archive plays = box %d (of %d)\n", k,
              sum(s[[k]] == s[[paste0("box_", k)]]), sum(s[[k]] == s[[paste0("play_", k)]]),
              sum(s[[paste0("play_", k)]] == s[[paste0("box_", k)]]), nrow(s)))
}
counting <- s[(s$pf != s$box_pf & s$play_pf == s$box_pf) | (s$fd != s$box_fd & s$play_fd == s$box_fd), ]
edited <- counting[counting$pf != counting$play_pf | counting$fd != counting$play_fd, ]
real <- counting[!(paste(counting$game_id, counting$player_id) %in% paste(edited$game_id, edited$player_id)), ]
if (nrow(edited)) {
  cat("\nours differs from today's archive plays (basket.co.il edited them after our load; re-run those games with game_ids= to take the edit):\n")
  print(edited[, c("game_id", "player_id", "pf", "play_pf", "box_pf", "fd", "play_fd", "box_fd")], row.names = FALSE)
}
if (nrow(real)) {
  cat("\nCOUNTING DIFFERENCE: ours differs from the box although we hold the same plays:\n")
  print(real[, c("game_id", "player_id", "pf", "play_pf", "box_pf", "fd", "play_fd", "box_fd")], row.names = FALSE)
  quit(status = 1)
}
cat("\nno counting difference\n")
