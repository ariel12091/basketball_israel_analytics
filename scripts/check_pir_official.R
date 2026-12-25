# Check the play-by-play PIR against EuroLeague's official box score.
#
# PIR = PTS + REB + AST + STL + BLK + FD - missed FG - missed FT - TOV - BLKA - PF,
# every part counted from play-by-play in euroleague.player_traditional_by_game.
# The official box score ("Valuation" and its parts) is stored at each load in
# euroleague.full_rosters.boxscore_stats. Read-only: one query, every game.
#
# Prints, per competition-season, how many player-games match, then which part
# differs for each one that does not.

readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))

PARTS <- c(pts = "Points", reb = "TotalRebounds", ast = "Assistances", stl = "Steals",
           blk = "BlocksFavour", fd = "FoulsReceived", tov = "Turnovers",
           blka = "BlocksAgainst", pf = "FoulsCommited", fgm = NA, fga = NA,
           ftm = "FreeThrowsMade", fta = "FreeThrowsAttempted")

x <- dbGetQuery(con, "
  SELECT s.competition, s.season::int AS season, t.game_id, t.team_id, t.player_id,
         t.pts, t.reb, t.ast, t.stl, t.blk, t.fd, t.tov, t.blka, t.pf, t.ftm, t.fta,
         t.fg2m + t.fg3m AS fgm, t.fg2a + t.fg3a AS fga,
         t.pts + t.reb + t.ast + t.stl + t.blk + t.fd - (t.fg2a + t.fg3a - t.fg2m - t.fg3m)
           - (t.fta - t.ftm) - t.tov - t.blka - t.pf AS pir,
         b ->> 'Valuation' AS b_pir, b ->> 'Points' AS b_pts, b ->> 'TotalRebounds' AS b_reb,
         b ->> 'Assistances' AS b_ast, b ->> 'Steals' AS b_stl, b ->> 'BlocksFavour' AS b_blk,
         b ->> 'FoulsReceived' AS b_fd, b ->> 'Turnovers' AS b_tov, b ->> 'BlocksAgainst' AS b_blka,
         b ->> 'FoulsCommited' AS b_pf, b ->> 'FreeThrowsMade' AS b_ftm,
         b ->> 'FreeThrowsAttempted' AS b_fta,
         (b ->> 'FieldGoalsMade2')::int + (b ->> 'FieldGoalsMade3')::int AS b_fgm,
         (b ->> 'FieldGoalsAttempted2')::int + (b ->> 'FieldGoalsAttempted3')::int AS b_fga
    FROM euroleague.player_traditional_by_game t
    JOIN euroleague.schedule s USING (game_id)
    JOIN euroleague.full_rosters fr
      ON fr.game_id = t.game_id AND fr.team_id = t.team_id AND fr.player_id = t.player_id
   CROSS JOIN LATERAL (SELECT fr.boxscore_stats AS b) z
   WHERE fr.boxscore_stats ? 'Valuation'")
num <- function(v) { v <- suppressWarnings(as.numeric(v)); v[is.na(v)] <- 0; v }
for (p in c("pir", names(PARTS))) x[[paste0("b_", p)]] <- num(x[[paste0("b_", p)]])

parts <- names(PARTS)
x$differs <- vapply(seq_len(nrow(x)), function(i) {
  d <- parts[vapply(parts, function(p) x[[p]][i] != x[[paste0("b_", p)]][i], logical(1))]
  if (length(d)) paste(d, collapse = "+") else ""
}, "")
x$pir_ok <- x$pir == x$b_pir

cat("PIR against the official Valuation, per competition-season\n")
by_season <- aggregate(cbind(player_games = 1, pir_differs = !x$pir_ok) ~ competition + season, x, sum)
print(by_season, row.names = FALSE)
cat(sprintf("\nall: %d player-games, PIR equal on %d, differs on %d (%.2f%%)\n",
            nrow(x), sum(x$pir_ok), sum(!x$pir_ok), 100 * mean(!x$pir_ok)))

bad <- x[!x$pir_ok, ]
if (nrow(bad)) {
  cat("\nwhich part differs, where PIR differs (a part may differ while PIR still matches)\n")
  print(sort(table(ifelse(bad$differs == "", "(no part: the formula)", bad$differs)), decreasing = TRUE))
  bad$gap <- bad$pir - bad$b_pir
  cat("\nPIR gap (ours - official):\n"); print(table(bad$gap))
  cat("\nfirst rows:\n")
  print(head(bad[, c("competition", "season", "game_id", "player_id", "pir", "b_pir", "differs",
                     "pf", "b_pf", "fd", "b_fd")], 12), row.names = FALSE)
}
part_only <- x[x$pir_ok & x$differs != "", ]
cat(sprintf("\nplayer-games where a part differs but PIR matches: %d\n", nrow(part_only)))
if (nrow(part_only)) print(sort(table(part_only$differs), decreasing = TRUE))
