S <- "C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/pir"
GY <- 2026L
log <- file(file.path(S, paste0(Sys.getenv("OUT_RDS", "season2026.rds"), ".log")), "w"); say <- function(...) { cat(format(Sys.time(), "%H:%M:%S"), ..., "\n", file = log); flush(log) }
readRenviron("app/.Renviron")
suppressMessages({library(DBI); library(RPostgres)})
con <- dbConnect(RPostgres::Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"),
  sslmode = Sys.getenv("PG_SSLMODE"), connect_timeout = 15L, bigint = "numeric")
q <- paste(readLines(file.path(S, Sys.getenv("PLAYS_SQL", "plays.sql"))), collapse = "\n")
pirq <- "
WITH act AS (
  SELECT DISTINCT ON (d.id) d.id, d.type, d.parameters_made AS made, d.parameters_points AS points,
         NULLIF(d.player_id, 0) AS player
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
   WHERE d.game_id = $1::int AND (d.type_lineup = 'offense' OR d.type_lineup IS NULL)
   ORDER BY d.id, (d.type_lineup = 'offense') DESC)
SELECT a.player AS player_id,
       sum(CASE WHEN a.type = 'shot' AND a.made = 'made' THEN a.points WHEN a.type = 'freeThrow' AND a.made = 'made' THEN 1 ELSE 0 END) AS pts,
       count(*) FILTER (WHERE a.type = 'rebound') AS reb,
       count(*) FILTER (WHERE a.type = 'rebound' AND false) AS dummy,
       count(*) FILTER (WHERE a.type = 'assist') AS ast,
       count(*) FILTER (WHERE a.type = 'steal') AS stl,
       count(*) FILTER (WHERE a.type = 'block') AS blk,
       count(*) FILTER (WHERE a.type = 'foul-drawn') AS fd,
       count(*) FILTER (WHERE a.type = 'shot' AND a.made <> 'made') AS miss_fg,
       count(*) FILTER (WHERE a.type = 'shot') AS fga,
       count(*) FILTER (WHERE a.type = 'freeThrow' AND a.made <> 'made') AS miss_ft,
       count(*) FILTER (WHERE a.type = 'freeThrow') AS fta,
       count(*) FILTER (WHERE a.type = 'turnover') AS tov,
       count(*) FILTER (WHERE a.type = 'shot' AND a.made = 'blocked') AS blka,
       count(*) FILTER (WHERE a.type = 'foul') AS pf
  FROM act a WHERE a.player IS NOT NULL GROUP BY a.player"
games <- dbGetQuery(con, "
  SELECT s.game_id, s.gn, s.game_type, s.game_date
    FROM basketball_test.schedule s
    JOIN basketball_test.etl_processed_games e ON e.game_id = s.game_id
   WHERE s.game_year = $1 ORDER BY s.game_date, s.game_id", params = list(GY))
say("games", nrow(games))
names_df <- dbGetQuery(con, "SELECT fr.team_id, fr.player_id, MIN(btrim(fr.team_name)) AS team_name,
  MIN(NULLIF(btrim(CONCAT_WS(' ', fr.firstname, fr.lastname)), '')) AS player_name
  FROM basketball_test.full_rosters fr WHERE fr.game_year = $1 AND fr.player_id > 0 GROUP BY fr.team_id, fr.player_id", params = list(GY))
roster <- dbGetQuery(con, "SELECT DISTINCT l.game_id, l.player_id, l.team_id FROM basketball_test.lineups_lookup l
  JOIN basketball_test.schedule s ON s.game_id = l.game_id WHERE s.game_year = $1", params = list(GY))
plays <- list(); pir <- list()
for (i in seq_len(nrow(games))) {
  g <- games$game_id[i]
  r <- tryCatch({
    p <- dbGetQuery(con, q, params = list(g))
    names(p) <- c("seq", "action_id", "period", "seconds_left", "team_id", "player_id", "line", "kind", "wpa", "pts", "lev")
    p$game_id <- g; plays[[as.character(g)]] <- p
    b <- dbGetQuery(con, pirq, params = list(g)); b$game_id <- g; pir[[as.character(g)]] <- b
    "ok" }, error = function(e) conditionMessage(e))
  if (r != "ok" || i %% 20 == 0) say(i, g, r)
}
saveRDS(list(games = games, names = names_df, roster = roster, plays = do.call(rbind, plays), pir = do.call(rbind, pir)),
        file.path(S, Sys.getenv("OUT_RDS", "season2026.rds")))
say("done", length(plays), "games")
dbDisconnect(con); close(log)
