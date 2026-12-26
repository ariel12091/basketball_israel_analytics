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
#   --task 3      the Task 3 gates against rating_dry (light: 6 + 5 games)
#   --heavy       run the gates on every 2025-26 game, and (task 3) list the 20
#                 players whose True PIR moves most (announce first)
#   --dry-drop    drop rating_dry
#   --apply       with CONFIRM_RATING_TRIPS=1, only on the user's "apply": deploy
#                 to basketball_test with the constants the rehearsal fitted
#                 into rating_dry, read the catalogue back, check that a missing
#                 row raises, re-rate every game (scripts/lib/refresh_player_ratings.R),
#                 then drop rating_dry
#
# The rehearsal, in order (heavy; tell the user first):
#   Rscript scripts/apply_rating_trips.R --dry-setup --task 1 --heavy
#   RATING_SCHEMA=rating_dry CONFIRM_RATING_CONSTANTS=1 Rscript scripts/fit_rating_play_constants.R --write
#   RATING_SCHEMA=rating_dry RATING_SEASONS=2026 RATING_LEAGUES=il Rscript scripts/fit_rating_play_constants.R
#   Rscript scripts/apply_rating_trips.R --task 3 --heavy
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
NEW_OBJECTS <- c("player_rating_play_constants", "player_rating_trips", "player_rating_plays", "player_rating_credits")
NEW_FILES <- c("sql/migrations/2026-12-26_rating_trips.sql", "sql/functions/player_rating_play_constants_for.sql",
               "sql/functions/player_rating_trips.sql", "sql/functions/player_rating_plays.sql",
               "sql/functions/player_rating_credits.sql")
# Constants for the light gates only (the 2025-26 scratch values); the heavy run
# replaces them with the fit (scripts/fit_rating_play_constants.R --write).
FIXTURE <- "(%s, 0.700, 0.752, 0.669, 0.80, 0.761, 0.080, 0.47, 0.161, 0.848, NULL, NULL, 'fixture')"

dry_schema <- function() {
  x(sprintf("DROP SCHEMA IF EXISTS %s CASCADE", DRY))
  x(sprintf("CREATE SCHEMA %s", DRY))
  for (f in NEW_FILES) x(to_dry(read_sql(f), NEW_OBJECTS))
  # the live walk, unchanged, as the reference
  before <- paste(system2("git", c("show", "origin/main:sql/functions/player_rating_plays.sql"), stdout = TRUE), collapse = "\n")
  x(gsub("basketball_test.player_rating_plays(", paste0(DRY, ".player_rating_plays__before("), before, fixed = TRUE))
  x(sprintf("INSERT INTO %s.player_rating_play_constants (league, p_first, p_last, p_and1, p_special, p_tech, c_bonus,
               foul_rate, bonus_extra, scale, n_trips, n_fouls, seasons) VALUES %s, %s", DRY,
            sprintf(FIXTURE, "'il'"), sprintf(FIXTURE, "'euro'")))
  cat("rating_dry created (fixture constants)\n")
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
    # the reference: free throws grouped by their parent straight from the
    # action table (the clock-grouped study counts, 895/3483/83, are not one)
    rc <- q("SELECT n, count(*) AS trips FROM (SELECT d.game_id, d.parent_action_id, count(DISTINCT d.id) AS n
               FROM basketball_test.df_pts_poss_lineups_longer_mv d
              WHERE d.game_id = ANY($1::int4[]) AND d.type = 'freeThrow' AND d.parent_action_id <> d.id
              GROUP BY 1, 2) z GROUP BY n ORDER BY n", list(paste0("{", paste(g26, collapse = ","), "}")))
    print(rc)
    ref <- setNames(rc$trips[rc$n <= 3], rc$n[rc$n <= 3])
    gate("classes_2026", all(abs(tb[names(ref)] / ref - 1) <= 0.03),
         sprintf("%d games (%.0fs)", length(g26), as.numeric(difftime(Sys.time(), t0, units = "secs"))))
  }
}

# ---- Task 3: the walk's pending trip and bonus step ------------------------
plays <- function(lg, g, fn) q(sprintf("SELECT seq, action_id, team_id, player_id, kind, val, lev, wpa FROM %s.%s($1::text, $2::int4)",
                                       DRY, fn), list(lg, g))
cst <- function(lg) q(sprintf("SELECT * FROM %s.player_rating_play_constants WHERE league = $1", DRY), list(lg))
ball_b <- function() q("SELECT ball_value FROM basketball_test.win_prob_model WHERE active")$ball_value
# the oracle: each free throw's expected value, as the spec defines it
ft_expect <- function(cl, t, k, b) {
  p <- ifelse(cl == "first", k$p_first, ifelse(cl == "special", k$p_special, ifelse(cl == "tech", k$p_tech,
       ifelse(cl == "and1", k$p_and1, k$p_last))))
  last <- cl %in% c("last", "and1") & t > 0
  ifelse(last, p * (1 - 2 * b) + (1 - p) * (b * (2 * 156 / 1172 - 1) - b), p)
}
check_game <- function(lg, g, k, b) {
  nw <- plays(lg, g, "player_rating_plays"); bf <- plays(lg, g, "player_rating_plays__before")
  tr <- trips(lg, g)
  key <- function(d) paste(d$seq, d$action_id, d$player_id, d$kind)
  m <- match(key(bf), key(nw)); extra <- setdiff(seq_len(nrow(nw)), m)
  same <- !anyNA(m) && max(abs(nw$wpa[m] - bf$wpa), 0) < 1e-12 && max(abs(nw$lev[m] - bf$lev), 0) < 1e-12 &&
          all(abs(nw$wpa[extra]) < 1e-12)
  ft <- tr[tr$kind == "freeThrow" & !is.na(tr$trip_id), ]; fo <- tr[tr$kind == "foul", ]
  aw <- fo[fo$awards_trip, ]; okt <- names(which(table(aw$trip_id) == 1))
  # the oracle's own reading of "drawn": a foul drawn row by a rostered player
  # of the other team, on the foul or (an and-one) on its shot, in the raw plays
  raw <- q(if (lg == "il") "SELECT d.id, d.parent_action_id AS pid, d.player_id, d.team_id FROM basketball_test.df_pts_poss_lineups_longer_mv d
                            JOIN basketball_test.lineups_lookup l ON l.game_id = d.game_id AND l.player_id = d.player_id AND l.team_id = d.team_id
                           WHERE d.game_id = $1 AND d.type = 'foul-drawn' AND d.type_lineup = 'offense'"
           else "SELECT w.id, w.pid, w.player AS player_id, r.team_id FROM euroleague.wpa_actions_v w
                   JOIN euroleague.full_rosters r ON r.game_id = w.game_id AND r.player_id = w.player
                  WHERE w.game_id = $1 AND w.type = 'foul-drawn'", list(g))
  raw <- unique(raw)
  # as the walk's partner: the first rostered foul-drawn row of each parent
  # (a feed that files the fouler first, EuroLeague game 1367, has no drawer)
  raw <- raw[order(raw$pid, raw$id), ]; raw <- raw[!duplicated(raw$pid), ]
  is_drawn <- function(fid, tid, ft) any(!is.na(raw$pid) & raw$pid %in% na.omit(c(fid, tid)) & raw$team_id != ft)
  ros <- q(if (lg == "il") "SELECT DISTINCT player_id FROM basketball_test.lineups_lookup WHERE game_id = $1"
           else "SELECT DISTINCT player_id FROM euroleague.full_rosters WHERE game_id = $1", list(g))$player_id
  ftp <- q(if (lg == "il") "SELECT DISTINCT id, player_id FROM basketball_test.df_pts_poss_lineups_longer_mv WHERE game_id = $1 AND type = 'freeThrow'"
           else "SELECT DISTINCT id, player AS player_id FROM euroleague.wpa_actions_v WHERE game_id = $1 AND type = 'freeThrow'", list(g))
  okt <- Filter(function(tid) {
    f <- aw[aw$trip_id == tid, ]
    fid <- ftp$player_id[ftp$id %in% ft$action_id[ft$trip_id == tid]]
    is_drawn(f$action_id, as.numeric(tid), f$foul_team_id) && all(fid %in% ros)
  }, okt)
  n_undrawn <- sum(table(aw$trip_id) == 1) - length(okt)
  ft_ok <- ft[as.character(ft$trip_id) %in% okt, ]
  ft_ok$e <- ft_expect(ft_ok$ft_class, ft_ok$t, k, b)
  tsum <- function(d, ids, tm) sum(d$val[d$action_id %in% ids & d$team_id == tm])
  act_team <- function(d, id) d$team_id[d$action_id == id & grepl("^free throw", d$kind)][1]
  res <- lapply(okt, function(tid) {
    ids <- c(as.numeric(tid), aw$action_id[aw$trip_id == tid], ft_ok$action_id[ft_ok$trip_id == tid])
    fts <- ft_ok[ft_ok$trip_id == tid, ]
    shoot <- act_team(rbind(nw, bf), fts$action_id[1])
    foul_t <- aw$foul_team_id[aw$trip_id == tid]
    is_and1 <- !(as.numeric(tid) %in% aw$action_id)
    r <- sum(fts$e) + if (is_and1 && fts$t[1] > 0) 2 * b else 0
    foul_id <- aw$action_id[aw$trip_id == tid]
    data.frame(drawn = any(nw$action_id == foul_id & nw$kind == "foul drawn"), tech = any(fts$ft_class == "tech"), trip = tid, shoot_diff = tsum(nw, ids, shoot) - tsum(bf, ids, shoot),
               foul_diff = if (length(foul_t) && !is.na(foul_t)) tsum(nw, ids, foul_t) - tsum(bf, ids, foul_t) else NA,
               r = r, buzzer = any(fts$t <= 0), fouler = foul_t, shooter_team = shoot,
               pre = any(aw$trip_id == tid & aw$counts_as_team_foul & aw$team_fouls_before < 4))
  })
  res <- do.call(rbind, res)
  if (is.null(res)) res <- data.frame(trip = character(), shoot_diff = numeric(), foul_diff = numeric(), r = numeric(),
    buzzer = logical(), fouler = integer(), shooter_team = integer(), pre = logical(), drawn = logical(), tech = logical())
  # what each side's total should move by: the fouler pays R and, before the
  # bonus, the bonus step, which the shooting team gains
  res$want_shoot <- ifelse(res$pre, k$c_bonus, 0)
  res$want_foul <- -res$r - ifelse(res$pre, k$c_bonus, 0)
  orph <- ft$action_id[!(as.character(ft$trip_id) %in% okt)]
  orph <- c(orph, tr$action_id[tr$kind == "freeThrow" & is.na(tr$trip_id)])
  orph_ok <- abs(sum(nw$val[nw$action_id %in% orph]) - sum(bf$val[bf$action_id %in% orph])) < 1e-9
  # team change: conceded trips' R, the bonus step committed and drawn
  pre <- fo[fo$counts_as_team_foul & fo$team_fouls_before < 4, ]
  pre <- pre[vapply(seq_len(nrow(pre)), function(i) is_drawn(pre$action_id[i], pre$trip_id[i], pre$foul_team_id[i]), logical(1)), ]
  teams <- unique(nw$team_id)
  tc <- vapply(teams, function(tm) {
    got <- sum(nw$val[nw$team_id == tm]) - sum(bf$val[bf$team_id == tm])
    want <- -sum(res$r[!is.na(res$fouler) & res$fouler == tm]) -
            k$c_bonus * sum(pre$foul_team_id == tm) + k$c_bonus * sum(pre$foul_team_id != tm)
    got - want
  }, numeric(1))
  # per free throw: new minus before = minus its expected value (shooter rows)
  fr <- merge(nw[grepl("^free throw", nw$kind), c("action_id", "player_id", "val")],
              bf[grepl("^free throw", bf$kind), c("action_id", "player_id", "val")], by = c("action_id", "player_id"))
  fr <- merge(fr, ft_ok[, c("action_id", "e", "ft_class")])
  pl <- function(d, sel = TRUE) { d <- d[sel, ]; if (!nrow(d)) return(setNames(numeric(), character()))
    tapply(d$val, d$player_id, sum) }
  ids <- unique(c(nw$player_id, bf$player_id))
  get <- function(v) { out <- setNames(numeric(length(ids)), ids); out[names(v)] <- v; out }
  mv <- data.frame(player_id = ids,
                   diff = get(pl(nw)) - get(pl(bf)),
                   fouls = get(pl(nw, nw$kind == "foul")) - get(pl(bf, bf$kind == "foul")),
                   drawn = get(pl(nw, nw$kind == "foul drawn")) - get(pl(bf, bf$kind == "foul drawn")))
  list(same = same, res = res, orph_ok = orph_ok, tc = tc, fr = fr, n_extra = length(extra), mv = mv, n_undrawn = n_undrawn)
}
if (identical(task, 3L)) {
  b <- ball_b()
  gs <- list(il = if (heavy) season_games_il(2026) else c(newest("il", 5), OT_GAME_IL),
             euro = if (heavy) q("SELECT game_id FROM euroleague.final_schedule WHERE is_home AND has_won IS NOT NULL AND game_year = 2026 ORDER BY game_id")$game_id
                    else newest("euro", 5))
  only <- Sys.getenv("TRIP_LEAGUES")
  if (nzchar(only)) gs <- gs[strsplit(only, ",")[[1]]]
  # TRIP_GAMES=a,b: recheck named games (with TRIP_LEAGUES naming their league)
  if (nzchar(Sys.getenv("TRIP_GAMES"))) gs <- lapply(gs, function(v) as.integer(strsplit(Sys.getenv("TRIP_GAMES"), ",")[[1]]))
  for (lg in names(gs)) {
    k <- cst(lg); t0 <- Sys.time()
    out <- lapply(gs[[lg]], function(g) tryCatch(check_game(lg, g, k, b), error = function(e) { cat("game", g, conditionMessage(e), "\n"); NULL }))
    names(out) <- gs[[lg]]; out <- Filter(Negate(is.null), out)
    # every game's results, so a failure is a lookup, not a rerun
    if (heavy) saveRDS(out, sprintf("C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/task3_%s.rds", lg))
    res <- do.call(rbind, lapply(names(out), function(g) cbind(game = g, out[[g]]$res)))
    fr <- do.call(rbind, lapply(out, `[[`, "fr"))
    gate(paste0("games_ran_", lg), length(out) == length(gs[[lg]]), sprintf("%d of %d games", length(out), length(gs[[lg]])))
    gate(paste0("wpa_lev_identical_", lg), all(vapply(out, `[[`, logical(1), "same")),
         sprintf("%d new rows (all wpa 0)", sum(vapply(out, `[[`, numeric(1), "n_extra"))))
    bad <- res[abs(res$shoot_diff - res$want_shoot) > 1e-9, ]
    gate(paste0("shooter_totals_", lg), nrow(bad) == 0 && all(res$drawn), sprintf("%d trips, %d at the buzzer, %d (%d technical) valued as before",
         nrow(res), sum(res$buzzer), sum(vapply(out, `[[`, numeric(1), "n_undrawn")), sum(res$tech)))
    if (nrow(bad)) print(head(bad, 10))
    badf <- res[!is.na(res$foul_diff) & abs(res$foul_diff - res$want_foul) > 1e-9, ]
    gate(paste0("fouler_charge_", lg), nrow(badf) == 0, sprintf("mean charge %.3f", mean(res$r)))
    if (nrow(badf)) print(head(badf, 10))
    tcg <- vapply(out, function(o) max(abs(o$tc)), numeric(1))
    gate(paste0("team_change_", lg), max(tcg) < 1e-9, if (any(tcg >= 1e-9)) paste("games", paste(names(tcg)[tcg >= 1e-9], collapse = ","),
         "off by", paste(sprintf("%.4f", tcg[tcg >= 1e-9]), collapse = ",")) else "")
    if (any(tcg >= 1e-9)) saveRDS(out[tcg >= 1e-9], sprintf("C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/tc_bad_%s.rds", lg))
    gate(paste0("ft_values_", lg), max(abs(fr$val.x - fr$val.y + fr$e)) < 1e-9, sprintf("%d free throws", nrow(fr)))
    gate(paste0("orphan_trips_", lg), all(vapply(out, `[[`, logical(1), "orph_ok")), "")
    cat(sprintf("%s: %d games (%.0fs)\n", lg, length(out), as.numeric(difftime(Sys.time(), t0, units = "secs"))))
    if (heavy) {
      # movers: True PIR per game before vs after, centred (k moves with the new sums)
      mv <- do.call(rbind, lapply(out, `[[`, "mv"))
      mv <- aggregate(cbind(diff, fouls, drawn) ~ player_id, mv, sum)
      tb <- if (lg == "il") "basketball_test.player_traditional_by_game" else "euroleague.player_traditional_by_game"
      ps <- q(sprintf("SELECT player_id, sum(poss_on_floor) AS poss, count(DISTINCT game_id) AS gp FROM %s
                       WHERE game_id = ANY($1::int8[]) GROUP BY player_id", tb), list(paste0("{", paste(names(out), collapse = ","), "}")))
      mv <- merge(mv, ps)
      dk <- sum(mv$diff) / sum(mv$poss)
      mv$centred_pg <- (mv$diff - dk * mv$poss) / mv$gp
      mv$fouls_pg <- mv$fouls / mv$gp; mv$drawn_pg <- mv$drawn / mv$gp
      reg <- mv[mv$gp >= 10, ]
      cat(sprintf("%s 2025-26: league shift per possession %.4f; players with 10+ games %d\n", lg, dk, nrow(reg)))
      cat("centred change per game, quantiles:\n"); print(round(quantile(reg$centred_pg, c(0, .05, .25, .5, .75, .95, 1)), 3))
      top <- reg[order(-abs(reg$centred_pg)), c("player_id", "gp", "centred_pg", "fouls_pg", "drawn_pg")][1:20, ]
      cat("the 20 who move most (per game: change, from fouls committed, from fouls drawn):\n"); print(top, row.names = FALSE, digits = 3)
      saveRDS(mv, sprintf("C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/movers_%s.rds", lg))
    }
    if (lg == "il") {
      ex <- fr[!duplicated(fr$ft_class), ]
      ex$new <- ex$val.x; ex$before <- ex$val.y
      cat("one free throw per class (val before -> new, expected value):\n"); print(ex[, c("action_id", "ft_class", "before", "new", "e")], row.names = FALSE)
    }
  }
  # credits_placed: every Israeli credit lands on an action row (an and-one's
  # player fouled included), and none is lost
  cg <- c(newest("il", 5), OT_GAME_IL)
  cp <- q(sprintf("SELECT count(*) FILTER (WHERE action_id IS NULL) AS lost, count(*) AS n, sum(val_raw) AS v
                   FROM %s.player_rating_credits('{%s}'::int4[])", DRY, paste(cg, collapse = ",")))
  vw <- sum(vapply(cg, function(g) sum(plays("il", g, "player_rating_plays")$val), numeric(1)))
  gate("credits_placed_il", cp$lost == 0 && abs(cp$v - vw) < 1e-6, sprintf("%d rows, %d without an action row", cp$n, cp$lost))
  # the same for EuroLeague's placement (euroleague/sql/074_player_rating.sql),
  # a copy pointed at the dry walk
  e74 <- read_sql("euroleague/sql/074_player_rating.sql")
  a <- regexpr("CREATE OR REPLACE FUNCTION euroleague.player_rating_credits", e74, fixed = TRUE)
  z <- regexpr("$function$;", substr(e74, a, nchar(e74)), fixed = TRUE)
  fn <- substr(e74, a, a + z + 10)
  fn <- gsub("euroleague.player_rating_credits(", paste0(DRY, ".player_rating_credits_euro("), fn, fixed = TRUE)
  fn <- gsub("basketball_test.player_rating_plays(", paste0(DRY, ".player_rating_plays("), fn, fixed = TRUE)
  x(fn)
  eg <- newest("euro", 5)
  ce <- q(sprintf("SELECT count(*) FILTER (WHERE source_event_order IS NULL) AS lost, count(*) AS n, sum(val_raw) AS v
                   FROM %s.player_rating_credits_euro('{%s}'::bigint[])", DRY, paste(eg, collapse = ",")))
  ve <- sum(vapply(eg, function(g) sum(plays("euro", g, "player_rating_plays")$val), numeric(1)))
  gate("credits_placed_euro", ce$lost == 0 && abs(ce$v - ve) < 1e-6, sprintf("%d rows, %d without an action row", ce$n, ce$lost))
  # walk_trips_agree: the twin act/roster CTEs are the same text
  # the text from "  act AS (" up to the CTE after roster; empty = not found
  cte <- function(f) { s <- gsub("\r", "", read_sql(f), fixed = TRUE)
    a <- regexpr("\n  act AS (", s, fixed = TRUE); r <- regexpr("\n  roster AS (", s, fixed = TRUE)
    if (a < 0 || r < 0) return("")
    rest <- substr(s, r + 1, nchar(s)); z <- regexpr("\n  -- |\n  [a-z_0-9]+ AS \\(", rest)
    if (z < 0) return("")
    substr(s, a, r + z - 1) }
  ca <- cte("sql/functions/player_rating_plays.sql"); cb <- cte("sql/functions/player_rating_trips.sql")
  gate("walk_trips_agree", nzchar(ca) && identical(ca, cb), sprintf("%d characters", nchar(ca)))
  # missing_constants: the error names the league, inside a rolled-back transaction
  x("BEGIN"); x(sprintf("DELETE FROM %s.player_rating_play_constants WHERE league = 'il'", DRY)); x("SAVEPOINT s")
  msg <- tryCatch({ plays("il", OT_GAME_IL, "player_rating_plays"); "no error" }, error = function(e) conditionMessage(e))
  x("ROLLBACK")
  gate("missing_constants", grepl("no play constants for league il", msg, fixed = TRUE), substr(msg, 1, 80))
  # timing
  tg <- head(if (is.null(gs$il)) newest("il", 20) else gs$il, 20)
  tm <- function(fn) { t0 <- Sys.time(); for (g in tg) plays("il", g, fn); as.numeric(difftime(Sys.time(), t0, units = "secs")) / length(tg) * 1000 }
  a0 <- tm("player_rating_plays__before"); a1 <- tm("player_rating_plays")
  gate("timing", a1 <= 1.2 * a0 + 30, sprintf("%.0f ms before, %.0f ms new, per game", a0, a1))
}

# ---- Task 4: apply -----------------------------------------------------------
if (flag("--apply")) {
  if (!identical(Sys.getenv("CONFIRM_RATING_TRIPS"), "1")) stop("--apply needs CONFIRM_RATING_TRIPS=1")
  fit <- q(sprintf("SELECT * FROM %s.player_rating_play_constants ORDER BY league", DRY))
  if (!identical(fit$league, c("euro", "il")) || any(fit$seasons == "fixture"))
    stop("rating_dry holds no fitted rows for both leagues: run the rehearsal's fit first")
  x("BEGIN")
  x("SET LOCAL lock_timeout = '5s'"); x("SET LOCAL statement_timeout = '5min'")
  ok <- tryCatch({
    x(read_sql("sql/migrations/2026-12-26_rating_trips.sql"))
    x(sprintf("INSERT INTO basketball_test.player_rating_play_constants SELECT * FROM %s.player_rating_play_constants", DRY))
    for (f in NEW_FILES[-1]) { x(read_sql(f)); cat("deployed", f, "\n") }
    x("COMMIT"); TRUE
  }, error = function(e) { x("ROLLBACK"); stop("apply rolled back: ", conditionMessage(e)) })
  # read the catalogue back
  cat_ <- q("SELECT (SELECT count(*) FROM basketball_test.player_rating_play_constants) AS rows,
                    (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                      WHERE n.nspname = 'basketball_test' AND p.proname IN ('player_rating_trips', 'player_rating_play_constants_for')) AS fns,
                    (SELECT prosrc LIKE '%player_rating_trips%' FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                      WHERE n.nspname = 'basketball_test' AND p.proname = 'player_rating_plays') AS walk_new,
                    (SELECT prosrc LIKE '%an and-one%' FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                      WHERE n.nspname = 'basketball_test' AND p.proname = 'player_rating_credits') AS credits_new,
                    has_function_privilege('service_role', 'basketball_test.player_rating_trips(text, integer)', 'EXECUTE') AS grant_trips,
                    has_function_privilege('service_role', 'basketball_test.player_rating_plays(text, integer)', 'EXECUTE') AS grant_plays,
                    has_table_privilege('service_role', 'basketball_test.player_rating_play_constants', 'SELECT') AS grant_table")
  print(cat_)
  gate("catalogue", cat_$rows == 2 && cat_$fns == 2 && cat_$walk_new && cat_$credits_new &&
                    cat_$grant_trips && cat_$grant_plays && cat_$grant_table, "")
  # a missing row raises (its own transaction, rolled back)
  x("BEGIN"); x("DELETE FROM basketball_test.player_rating_play_constants WHERE league = 'il'")
  msg <- tryCatch({ q("SELECT * FROM basketball_test.player_rating_plays('il', $1::int4)", list(OT_GAME_IL)); "no error" },
                  error = function(e) conditionMessage(e))
  x("ROLLBACK")
  gate("missing_constants_live", grepl("no play constants for league il", msg, fixed = TRUE), substr(msg, 1, 80))
  if (length(failed)) stop("FAILED after commit: ", paste(failed, collapse = ", "), " (the re-rate did not run)")
  source("scripts/lib/refresh_player_ratings.R")
  refresh_player_ratings(con)
  x(sprintf("DROP SCHEMA IF EXISTS %s CASCADE", DRY)); cat("rating_dry dropped\n")
}

if (length(failed)) stop("FAILED: ", paste(failed, collapse = ", "))
cat("done\n")
