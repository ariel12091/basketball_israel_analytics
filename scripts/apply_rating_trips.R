# Apply True PIR's free-throw trips and bonus step
# (docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md,
# plan docs/superpowers/plans/2026-12-26-rating-free-throw-trips.md).
#
# Nothing here touches a live function or table without --apply and
# CONFIRM_RATING_TRIPS=1 (only on the user's word "apply").
#
#   --dry-setup   create the throwaway schema rating_dry with copies of the new
#                 objects (committed, so the fit script can read it); reads
#                 nothing heavy
#   --task 1      the Task 1 gates against rating_dry (light: a few games)
#   --heavy       add the gates that read a full season (announce first)
#   --dry-drop    drop rating_dry
#
# Connects as the ETL role on port 5432 (etl/.Renviron).

args <- commandArgs(TRUE)
flag <- function(f) f %in% args
task <- if (flag("--task")) as.integer(args[which(args == "--task") + 1]) else NA_integer_
heavy <- flag("--heavy")

readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
read_sql <- function(f) paste(readLines(f, warn = FALSE), collapse = "\n")
failed <- character()
gate <- function(name, ok, detail = "") {
  cat(sprintf("%-4s %-22s %s\n", if (isTRUE(ok)) "ok" else "FAIL", name, detail))
  if (!isTRUE(ok)) failed <<- c(failed, name)
}
DRY <- "rating_dry"
# The new objects, renamed into the dry schema (exact strings, no regex).
to_dry <- function(sql, names) {
  for (n in names) sql <- gsub(paste0("basketball_test.", n), paste0(DRY, ".", n), sql, fixed = TRUE)
  sql
}
NEW_OBJECTS <- c("player_rating_play_constants", "player_rating_trips")

dry_schema <- function() {
  x(sprintf("DROP SCHEMA IF EXISTS %s CASCADE", DRY))
  x(sprintf("CREATE SCHEMA %s", DRY))
  x(to_dry(read_sql("sql/migrations/2026-12-26_rating_trips.sql"), NEW_OBJECTS))
  x(to_dry(read_sql("sql/functions/player_rating_trips.sql"), NEW_OBJECTS))
  cat("rating_dry created\n")
}
if (flag("--dry-setup")) dry_schema()
if (flag("--dry-drop")) { x(sprintf("DROP SCHEMA IF EXISTS %s CASCADE", DRY)); cat("rating_dry dropped\n") }

trips <- function(lg, g, schema = DRY)
  q(sprintf("SELECT * FROM %s.player_rating_trips($1::text, $2::int4)", schema), list(lg, g))
newest <- function(lg, n) {
  if (lg == "il") q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home AND has_won IS NOT NULL
                     ORDER BY game_date DESC, game_id DESC LIMIT $1", list(n))$game_id
  else q("SELECT game_id FROM euroleague.final_schedule WHERE is_home AND has_won IS NOT NULL
          ORDER BY game_date DESC, game_id DESC LIMIT $1", list(n))$game_id
}
season_games_il <- function(y) q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home AND has_won IS NOT NULL
                                  AND game_year = $1 ORDER BY game_id", list(y))$game_id

# ---- Task 1: trips and team fouls ------------------------------------------
OT_GAME_IL <- 56L   # 2025-26, has an overtime (local play-by-play)
if (identical(task, 1L)) {
  # ot_count: overtime fouls continue the team's Q4 count
  tr <- trips("il", OT_GAME_IL)
  per <- q("SELECT DISTINCT id::bigint AS action_id, quarter FROM basketball_test.df_pts_poss_lineups_longer_mv
            WHERE game_id = $1 AND type = 'foul'", list(OT_GAME_IL))
  f <- merge(tr[tr$kind == "foul" & tr$counts_as_team_foul, ], per)
  f <- f[order(f$foul_team_id, f$action_id), ]
  ot <- f[f$quarter > 4, ]
  ok <- nrow(ot) > 0 && all(ot$per_group == 4) && all(vapply(seq_len(nrow(ot)), function(i) {
    tm <- ot$foul_team_id[i]
    ot$team_fouls_before[i] == sum(f$foul_team_id == tm & f$quarter >= 4 & f$action_id < ot$action_id[i])
  }, logical(1)))
  gate("ot_count", ok, sprintf("game %d: %d overtime fouls", OT_GAME_IL, nrow(ot)))

  games <- c(newest("il", 5), OT_GAME_IL)
  all_tr <- do.call(rbind, lapply(games, function(g) cbind(game_id = g, trips("il", g))))
  ft <- all_tr[all_tr$kind == "freeThrow", ]; fo <- all_tr[all_tr$kind == "foul", ]
  tech <- q(sprintf("SELECT DISTINCT game_id, id::bigint AS action_id FROM basketball_test.df_pts_poss_lineups_longer_mv
                     WHERE game_id IN (%s) AND type = 'foul' AND parameters_type ~* 'technical'", paste(games, collapse = ",")))
  m <- merge(tech, fo)
  gate("tech_not_counted", nrow(m) == nrow(tech) && !any(m$counts_as_team_foul),
       sprintf("%d technical fouls in %d games", nrow(tech), length(games)))
  one_last <- tapply(ft$ft_pos == ft$ft_n, paste(ft$game_id, ft$trip_id), sum)
  gate("one_last_per_trip", all(one_last[!grepl("NA$", names(one_last))] == 1),
       sprintf("%d trips; sizes %s", length(one_last), paste(names(table(ft$ft_n)), table(ft$ft_n), sep = ":", collapse = " ")))
  gate("long_trips", all(ft$ft_n <= 3), sprintf("largest trip %d", max(ft$ft_n)))
  gate("orphans_listed", TRUE, sprintf("%d free throws with no trip", sum(is.na(ft$trip_id))))
  aw <- fo[fo$awards_trip, ]
  ft_trips <- unique(paste(ft$game_id, ft$trip_id)[!is.na(ft$trip_id)])
  gate("trips_have_fouls", all(ft_trips %in% paste(aw$game_id, aw$trip_id)) &&
         !anyDuplicated(paste(aw$game_id, aw$trip_id)),
       sprintf("%d awarding fouls; classes %s", nrow(aw), paste(names(table(ft$ft_class)), table(ft$ft_class), sep = ":", collapse = " ")))

  eg <- newest("euro", 20)
  ek <- q(sprintf("SELECT DISTINCT ptype, player IS NOT NULL AS has_player FROM euroleague.wpa_actions_v
                   WHERE game_id IN (%s) AND type = 'foul' ORDER BY 1", paste(eg, collapse = ",")))
  etr <- do.call(rbind, lapply(eg, function(g) cbind(game_id = g, trips("euro", g))))
  ef <- etr[etr$kind == "foul", ]
  act <- q(sprintf("SELECT game_id, id::bigint AS action_id, ptype FROM euroleague.wpa_actions_v
                    WHERE game_id IN (%s) AND type = 'foul'", paste(eg, collapse = ",")))
  em <- merge(ef, act)
  tab <- aggregate(counts_as_team_foul ~ ptype, em, function(v) mean(v))
  print(tab)
  ok <- all(tab$counts_as_team_foul[grepl("technical", tab$ptype, ignore.case = TRUE)] == 0) &&
        all(tab$counts_as_team_foul[grepl("unsportsmanlike|disqualif", tab$ptype, ignore.case = TRUE)] > 0)
  ef_t <- etr[etr$kind == "freeThrow", ]
  gate("euro_foul_kinds", ok, sprintf("%d games; EuroLeague classes %s", length(eg),
       paste(names(table(ef_t$ft_class)), table(ef_t$ft_class), sep = ":", collapse = " ")))

  if (heavy) {
    g26 <- season_games_il(2026)
    t0 <- Sys.time()
    s <- do.call(rbind, lapply(g26, function(g) { r <- trips("il", g); r <- r[r$kind == "freeThrow" & r$ft_pos == 1 & !is.na(r$trip_id), ]; data.frame(n = r$ft_n) }))
    tb <- table(s$n); print(tb)
    ref <- c(`1` = 895, `2` = 3483, `3` = 83)
    gate("classes_2026", all(abs(tb[names(ref)] / ref - 1) <= 0.03),
         sprintf("%d games (%.0fs)", length(g26), as.numeric(difftime(Sys.time(), t0, units = "secs"))))
  }
}

if (length(failed)) stop("FAILED: ", paste(failed, collapse = ", "))
cat("done\n")
