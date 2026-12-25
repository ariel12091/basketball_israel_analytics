# Apply the player rating to EuroLeague (euroleague/sql/074_player_rating.sql;
# docs/superpowers/specs/2026-12-25-player-rating-design.md, plan
# docs/superpowers/plans/2026-12-25-player-rating.md Task 5).
#
# Dry run by default (see the apply section for --rehearse and --apply): one transaction that builds temporary copies of the three
# per-game tables for the games in scope, loads 074 onto them (every function,
# view and the season view as pg_temp objects), runs every gate, then ROLLBACK.
# Nothing live is touched. The Israeli script (apply_player_rating.R) is the
# model; this one is EuroLeague's schema, codes and box score.
#
# RATING_SCOPE: light (default; the latest 3 games of each competition in its
# latest season, plus overtime game 1681) or season (every game of each
# competition's latest season: heavy, ask first).

args <- commandArgs(TRUE)
scope <- Sys.getenv("RATING_SCOPE", "light")

readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
secs <- function(t0) as.numeric(difftime(Sys.time(), t0, units = "secs"))
failed <- character()
gate <- function(name, ok, detail = "") {
  cat(sprintf("%-4s %-28s %s\n", if (isTRUE(ok)) "ok" else "FAIL", name, detail))
  if (!isTRUE(ok)) failed <<- c(failed, name)
}
int_array <- function(v) paste0("{", paste(v, collapse = ","), "}")

# RATING_MIGRATION: another version of 074 to test (default the committed one);
# RATING_DUMP: an .rds path to save every reader's output for comparison.
MIGRATION <- Sys.getenv("RATING_MIGRATION", "euroleague/sql/074_player_rating.sql")
dump <- list()
dump_path <- Sys.getenv("RATING_DUMP", "")
RATING_COLS <- c("pf", "fd", "blka", "used_poss", "val_raw", "lev_raw", "lev_abs_w", "val_abs")
FNS <- c("player_rating_credits", "refresh_player_rating_actions_for_games", "refresh_player_stats_actions_for_games",
         "refresh_default_clutch_player_for_games", "refresh_player_traditional_by_game_for_games",
         "player_rating_constants", "get_player_traditional_pergame",
         "get_player_traditional_standard_clutch", "get_player_traditional_custom_clutch")
TABLES <- c("player_stats_actions_by_game", "default_clutch_player_totals_by_game", "player_traditional_by_game")
OT_GAME <- 1681L

# 074 on pg_temp objects: functions, tables and the view renamed, grants
# dropped, the season view a temporary table (built after the refreshes).
temp_sql <- function() {
  sql <- paste(readLines(MIGRATION, warn = FALSE), collapse = "\n")
  parts <- strsplit(sql, "DROP MATERIALIZED VIEW IF EXISTS euroleague.player_traditional_stats_mv;", fixed = TRUE)[[1]]
  if (length(parts) != 2) stop("074: cannot find the season view")
  fix <- function(s) {
    s <- paste(grep("^(GRANT|REVOKE) ", strsplit(s, "\n")[[1]], value = TRUE, invert = TRUE), collapse = "\n")
    for (fn in FNS) s <- gsub(paste0("euroleague.", fn, "("), paste0("pg_temp.", fn, "("), s, fixed = TRUE)
    for (tb in c(TABLES, "player_stats_action_context", "player_rating_actions"))
      s <- gsub(paste0("euroleague\\.", tb, "(?![A-Za-z0-9_])"), paste0("pg_temp.", tb), s, perl = TRUE)
    left <- FNS[vapply(FNS, function(fn) grepl(paste0("euroleague.", fn, "("), s, fixed = TRUE), logical(1))]
    if (length(left)) stop("temp_sql left live references to: ", paste(left, collapse = ", "))
    s
  }
  mv <- fix(parts[2])
  mv <- paste(grep("^CREATE (UNIQUE )?INDEX ", strsplit(mv, "\n")[[1]], value = TRUE, invert = TRUE), collapse = "\n")
  mv <- sub("CREATE MATERIALIZED VIEW euroleague.player_traditional_stats_mv AS",
            "CREATE TEMP TABLE player_traditional_stats_mv AS", mv, fixed = TRUE)
  if (!grepl("CREATE TEMP TABLE player_traditional_stats_mv AS", mv, fixed = TRUE)) stop("074: season view not rewritten")
  list(main = fix(parts[1]), mv = mv)
}

# The games in scope, by competition: each competition's latest season.
sum_cols <- paste(sprintf("sum(%1$s)::float8 AS %1$s", RATING_COLS), collapse = ", ")
RC <- c("pir", "value", "lev_value")
gap <- function(a, b, cols = RC) {
  m <- merge(a[c("team_id", "player_id", cols)], b[c("team_id", "player_id", cols)], by = c("team_id", "player_id"))
  list(n = nrow(m), only = nrow(a) + nrow(b) - 2 * nrow(m),
       gap = max(sapply(cols, function(k) max(abs(as.numeric(m[[paste0(k, ".x")]]) - as.numeric(m[[paste0(k, ".y")]])), 0))))
}

# ---- apply ---------------------------------------------------------------------
# --apply (with CONFIRM_RATING_APPLY=1) writes to the live schema in three stages.
# --rehearse runs stages 1 and 2 for real (both invisible to the site) and stage
# 3 in a transaction that rolls back.
#   1  the side table, the two small tables' new columns (empty, unread), the
#      credits and side-table functions. One transaction.
#   2  fills the side table, 20 games per transaction; resumes where it stopped.
#      Nothing reads it yet.
#   3  one transaction: the rest of 074 (refresh functions, view, readers),
#      both small tables refreshed for every game, gates, then the season view
#      rebuilt (locked only for its build) and gated. COMMIT only if every gate
#      passes; the side table stays either way.
# It never rewrites the 1 GB action table.
mode <- if ("--apply" %in% args) "apply" else if ("--rehearse" %in% args) "rehearse" else "dry"
if (mode != "dry") {
  if (!identical(Sys.getenv("CONFIRM_RATING_APPLY"), "1")) stop("set CONFIRM_RATING_APPLY=1 to write to the live schema")
  sql <- paste(readLines(MIGRATION, warn = FALSE), collapse = "\n")
  cut1 <- regexpr("-- -{20,}\n-- The action rows:", sql)
  cut3 <- regexpr("DROP MATERIALIZED VIEW IF EXISTS euroleague.player_traditional_stats_mv;", sql, fixed = TRUE)
  if (cut1 < 0 || cut3 < 0) stop("074: cannot find the stage markers")
  stage1 <- substr(sql, 1, cut1 - 1); stage3_main <- substr(sql, 1, cut3 - 1); stage3_mv <- substr(sql, cut3, nchar(sql))
  no_load <- function() {
    r <- q("SELECT count(*) AS n FROM euroleague.load_runs WHERE status = 'running' AND started_at > now() - interval '6 hours'")
    if (r$n > 0) stop("a EuroLeague load is running: try again after it finishes")
  }
  no_load()
  t0 <- Sys.time()
  x("BEGIN"); x("SET LOCAL statement_timeout = '5min'"); x("SET LOCAL lock_timeout = '10s'")
  x(stage1); x("COMMIT")
  cat(sprintf("stage 1: side table and functions committed (%.0fs)\n", secs(t0)))

  all_games <- q("SELECT DISTINCT game_id FROM euroleague.player_traditional_by_game ORDER BY 1")$game_id
  todo <- setdiff(all_games, q("SELECT DISTINCT game_id FROM euroleague.player_rating_actions")$game_id)
  cat(sprintf("stage 2: %d games, %d to fill\n", length(all_games), length(todo)))
  t2 <- Sys.time(); done <- 0
  for (b in split(todo, ceiling(seq_along(todo) / 20))) {
    x("BEGIN"); x("SET LOCAL statement_timeout = '30min'"); x("SET LOCAL work_mem = '256MB'")
    x(sprintf("SELECT euroleague.refresh_player_rating_actions_for_games(%s)", sprintf("'%s'::bigint[]", int_array(b))))
    x("COMMIT")
    done <- done + length(b); el <- secs(t2)
    cat(sprintf("  %d/%d games (%.0fs, about %.0f min left)\n", done, length(todo), el, el / done * (length(todo) - done) / 60))
  }
  sz <- q("SELECT count(*) AS n, pg_size_pretty(pg_total_relation_size('euroleague.player_rating_actions')) AS size FROM euroleague.player_rating_actions")
  cat(sprintf("stage 2: side table %s rows, %s\n", sz$n, sz$size))

  no_load()
  t3 <- Sys.time()
  x("BEGIN"); x("SET LOCAL statement_timeout = '30min'"); x("SET LOCAL lock_timeout = '10s'"); x("SET LOCAL work_mem = '256MB'")
  # games loaded since stage 2 started
  late <- setdiff(q("SELECT DISTINCT game_id FROM euroleague.player_traditional_by_game")$game_id,
                  q("SELECT DISTINCT game_id FROM euroleague.player_rating_actions")$game_id)
  if (length(late)) x(sprintf("SELECT euroleague.refresh_player_rating_actions_for_games('%s'::bigint[])", int_array(late)))
  x("CREATE TEMP TABLE old_pg ON COMMIT DROP AS SELECT * FROM euroleague.player_traditional_by_game")
  x("CREATE TEMP TABLE old_dc ON COMMIT DROP AS SELECT * FROM euroleague.default_clutch_player_totals_by_game")
  x("CREATE TEMP TABLE old_mv ON COMMIT DROP AS SELECT * FROM euroleague.player_traditional_stats_mv")
  x(stage3_main)
  x("SELECT euroleague.refresh_default_clutch_player_for_games(NULL)")
  x("SELECT euroleague.refresh_player_traditional_by_game_for_games(NULL)")
  cat(sprintf("stage 3: functions replaced, both small tables refreshed (%.0fs)\n", secs(t3)))
  failed <- character()
  cols_of <- function(tb) setdiff(q(sprintf("SELECT column_name FROM information_schema.columns WHERE table_schema = 'euroleague'
                                              AND table_name = '%s' ORDER BY ordinal_position", tb))$column_name, c(RATING_COLS, "derived_at"))
  pg_cols <- paste(cols_of("player_traditional_by_game"), collapse = ", ")
  d <- q(sprintf("SELECT (SELECT count(*) FROM old_pg) AS n_old, (SELECT count(*) FROM euroleague.player_traditional_by_game) AS n_new,
                   (SELECT count(*) FROM (SELECT %1$s FROM old_pg EXCEPT SELECT %1$s FROM euroleague.player_traditional_by_game) z) AS gone,
                   (SELECT count(*) FROM (SELECT %1$s FROM euroleague.player_traditional_by_game EXCEPT SELECT %1$s FROM old_pg) z) AS added", pg_cols))
  gate("per_game_unchanged", d$n_old == d$n_new && d$gone == 0 && d$added == 0,
       sprintf("%d rows before, %d after; rows differing in the old columns: %d gone, %d new", d$n_old, d$n_new, d$gone, d$added))
  other <- setdiff(cols_of("default_clutch_player_totals_by_game"), c("game_id", "team_id", "player_id", "reb", "dreb", "stl", "blk"))
  fx <- q(sprintf("SELECT
      (SELECT count(*) FROM old_dc o JOIN euroleague.default_clutch_player_totals_by_game n USING (game_id, team_id, player_id) WHERE %s) AS other_moved,
      (SELECT count(*) FROM old_dc o JOIN euroleague.default_clutch_player_totals_by_game n USING (game_id, team_id, player_id)
        WHERE (o.reb, o.dreb, o.stl, o.blk) IS DISTINCT FROM (n.reb, n.dreb, n.stl, n.blk)) AS defence_moved,
      (SELECT count(*) FROM old_dc o JOIN euroleague.default_clutch_player_totals_by_game n USING (game_id, team_id, player_id)
        WHERE n.reb < o.reb OR n.dreb < o.dreb OR n.stl < o.stl OR n.blk < o.blk) AS went_down,
      (SELECT count(*) FROM old_dc o WHERE NOT EXISTS (SELECT 1 FROM euroleague.default_clutch_player_totals_by_game n
         WHERE n.game_id = o.game_id AND n.team_id = o.team_id AND n.player_id = o.player_id)) AS rows_gone,
      (SELECT count(*) FROM old_dc o WHERE NOT EXISTS (SELECT 1 FROM euroleague.default_clutch_player_totals_by_game n
         WHERE n.game_id = o.game_id AND n.team_id = o.team_id AND n.player_id = o.player_id)
         AND EXISTS (SELECT 1 FROM euroleague.full_rosters fr WHERE fr.game_id = o.game_id AND fr.team_id = o.team_id AND fr.player_id = o.player_id)) AS own_rows_gone,
      (SELECT count(*) FROM euroleague.default_clutch_player_totals_by_game n WHERE NOT EXISTS (SELECT 1 FROM old_dc o
         WHERE o.game_id = n.game_id AND o.team_id = n.team_id AND o.player_id = n.player_id)) AS rows_new,
      (SELECT count(*) FROM euroleague.default_clutch_player_totals_by_game n WHERE NOT EXISTS (SELECT 1 FROM old_dc o
         WHERE o.game_id = n.game_id AND o.team_id = n.team_id AND o.player_id = n.player_id) AND (%s)) AS new_with_other",
    paste(sprintf("o.%1$s IS DISTINCT FROM n.%1$s", other), collapse = " OR "),
    paste(sprintf("n.%s <> 0", c("pts", "oreb", "ast", "tov", "fg2m", "fg2a", "fg3m", "fg3a", "ftm", "fta", "player_ts_poss", "player_tov")), collapse = " OR ")))
  # new rows: a player whose only play in the window (a foul, a steal, a
  # substitution) used to be filed under the opponent; they may hold only
  # defensive counts and the rating's columns
  gate("clutch_fix_scope", fx$other_moved == 0 && fx$went_down == 0 && fx$own_rows_gone == 0 && fx$new_with_other == 0,
       sprintf("reb/dreb/stl/blk changed on %d rows (none lower: %s), other columns changed %d, rows gone %d (%d on the player's own team), new rows %d (%d with other counts)",
               fx$defence_moved, fx$went_down == 0, fx$other_moved, fx$rows_gone, fx$own_rows_gone, fx$rows_new, fx$new_with_other))
  tw <- q(sprintf("WITH a AS (SELECT a.team_id, a.action_player_id AS player_id, %s FROM euroleague.player_stats_action_context a
                     WHERE a.action_player_id IS NOT NULL GROUP BY 1, 2),
                   g AS (SELECT team_id, player_id, %s FROM euroleague.player_traditional_by_game GROUP BY 1, 2)
                   SELECT count(*) AS n, max(greatest(%s)) AS gap FROM g JOIN a USING (team_id, player_id)",
                  sum_cols, sum_cols, paste(sprintf("abs(g.%1$s - a.%1$s)", RATING_COLS), collapse = ", ")))
  gate("twin_game", tw$gap < 1e-6, sprintf("%d players: per-game table vs the side table, largest gap %.1e", tw$n, tw$gap))
  tot <- q("SELECT (SELECT sum(val_raw) FROM euroleague.player_traditional_by_game) AS g, (SELECT sum(val_raw) FROM euroleague.player_rating_actions) AS s")
  gate("credit_kept", abs(tot$g - tot$s) < 1e-6, sprintf("per-game table %.4f, side table %.4f", tot$g, tot$s))
  bx <- q("SELECT count(*) AS n,
             sum((t.pf <> coalesce((fr.boxscore_stats ->> 'FoulsCommited')::int, 0))::int) AS pf,
             sum((t.fd <> coalesce((fr.boxscore_stats ->> 'FoulsReceived')::int, 0))::int) AS fd,
             sum((t.blka <> coalesce((fr.boxscore_stats ->> 'BlocksAgainst')::int, 0))::int) AS blka,
             sum((t.pts + t.reb + t.ast + t.stl + t.blk + t.fd - (t.fg2a + t.fg3a - t.fg2m - t.fg3m) - (t.fta - t.ftm) - t.tov - t.blka - t.pf
                  <> coalesce((fr.boxscore_stats ->> 'Valuation')::int, 0))::int) AS pir
           FROM euroleague.player_traditional_by_game t
           JOIN euroleague.full_rosters fr ON fr.game_id = t.game_id AND fr.team_id = t.team_id AND fr.player_id = t.player_id")
  gate("pir_matches_box", max(bx$pf, bx$fd, bx$blka, bx$pir) <= 0.02 * bx$n,
       sprintf("%d player-games; differ from the box score: pf %d, fd %d, blka %d, pir %d (at most 2%%)", bx$n, bx$pf, bx$fd, bx$blka, bx$pir))
  seasons <- q("SELECT DISTINCT s.competition, s.season::int AS gy FROM euroleague.schedule s
                JOIN euroleague.player_traditional_by_game t USING (game_id) ORDER BY 1, 2")
  for (i in seq_len(nrow(seasons))) {
    comp <- seasons$competition[i]; gy <- seasons$gy[i]; tag <- paste(comp, gy)
    cen <- q("SELECT abs(sum(rf.value)) / nullif(sum(abs(rf.value)), 0) AS v, abs(sum(rf.lev_value)) / nullif(sum(abs(rf.lev_value)), 0) AS l
              FROM (SELECT t.team_id, t.player_id, sum(t.val_raw) AS v, sum(t.lev_raw) AS l, sum(t.used_poss)::int4 AS u, sum(t.poss_on_floor)::int4 AS p
                      FROM euroleague.player_traditional_by_game t JOIN euroleague.schedule s USING (game_id)
                     WHERE s.competition = $1 AND s.season = $2 GROUP BY 1, 2) x
              CROSS JOIN euroleague.player_rating_constants($1::text, $2::int4) c
              CROSS JOIN LATERAL basketball_test.player_rating_finish(x.v, x.l, x.u, x.p, c.k_val, c.k_lev, c.n, c.u) rf", list(comp, gy))
    pg <- q("SELECT * FROM euroleague.get_player_traditional_pergame($1::text, $2::int4)", list(comp, gy))
    sc <- q("SELECT * FROM euroleague.get_player_traditional_standard_clutch($1::text, $2::int4)", list(comp, gy))
    cc <- q("SELECT * FROM euroleague.get_player_traditional_custom_clutch($1::text, $2::int4, p_max_margin => 5, p_margin_status => 'all', p_max_time_remaining => 300)", list(comp, gy))
    g <- gap(sc, cc)
    # the standard reader lists every player of the season, the custom one only
    # those with a play in the window: compare the players both return
    gate(paste("season", tag), max(unlist(cen)) < 1e-9 && nrow(pg) > 50 && mean(!is.na(pg$value)) > 0.9 && g$n > 5 && g$gap < 1e-9,
         sprintf("centred %.1e/%.1e; %d of %d players with a value; standard vs custom 5/300: %d players in both, largest gap %.2g",
                 cen$v, cen$l, sum(!is.na(pg$value)), nrow(pg), g$n, g$gap))
  }
  if (length(failed)) { x("ROLLBACK"); stop("stage 3 rolled back (side table kept): ", paste(failed, collapse = ", ")) }
  x(stage3_mv)
  mv_cols <- paste(setdiff(q("SELECT attname FROM pg_attribute WHERE attrelid = 'old_mv'::regclass AND attnum > 0 AND NOT attisdropped")$attname,
                           c("pir", "value", "lev_value")), collapse = ", ")
  mv_cols <- paste(sprintf('"%s"', strsplit(mv_cols, ", ", fixed = TRUE)[[1]]), collapse = ", ")
  d <- q(sprintf("SELECT (SELECT count(*) FROM old_mv) AS n_old, (SELECT count(*) FROM euroleague.player_traditional_stats_mv) AS n_new,
                   (SELECT count(*) FROM (SELECT %1$s FROM old_mv EXCEPT SELECT %1$s FROM euroleague.player_traditional_stats_mv) z) AS diff", mv_cols))
  gate("season_view_unchanged", d$n_old == d$n_new && d$diff == 0, sprintf("%d rows before, %d after, %d differing in the old columns", d$n_old, d$n_new, d$diff))
  for (i in seq_len(nrow(seasons))) {
    comp <- seasons$competition[i]; gy <- seasons$gy[i]
    mv <- q("SELECT * FROM euroleague.player_traditional_stats_mv WHERE competition = $1 AND game_year = $2", list(comp, gy))
    g <- gap(mv, q("SELECT * FROM euroleague.get_player_traditional_pergame($1::text, $2::int4)", list(comp, gy)))
    gate(paste("season_view_equals_reader", comp, gy), g$gap < 1e-9 && g$only == 0, sprintf("%d players, largest gap %.2g, %d on one side", g$n, g$gap, g$only))
  }
  gr <- q("SELECT has_function_privilege('app_readonly', 'euroleague.get_player_traditional_pergame(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer)', 'EXECUTE') AS pergame,
                  has_function_privilege('app_readonly', 'euroleague.get_player_traditional_standard_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, integer, integer)', 'EXECUTE') AS standard,
                  has_function_privilege('app_readonly', 'euroleague.get_player_traditional_custom_clutch(text, integer, date, date, text, text, text, text, text, text, integer, text, integer, text, integer, boolean, integer, integer, integer)', 'EXECUTE') AS custom,
                  has_table_privilege('app_readonly', 'euroleague.player_traditional_stats_mv', 'SELECT') AS season_view,
                  has_function_privilege('app_readonly', 'euroleague.player_rating_constants(text, integer, integer, text, integer, boolean, boolean)', 'EXECUTE') AS helper")
  gate("grants", gr$pergame && gr$standard && gr$custom && gr$season_view && !gr$helper,
       sprintf("app_readonly: readers %s/%s/%s, season view %s, helper %s (should be FALSE)", gr$pergame, gr$standard, gr$custom, gr$season_view, gr$helper))
  if (length(failed) || mode == "rehearse") {
    x("ROLLBACK")
    if (length(failed)) stop("stage 3 rolled back (side table kept): ", paste(failed, collapse = ", "))
    cat(sprintf("REHEARSAL: every stage 3 gate ok; rolled back (%.0fs)\n", secs(t3)))
  } else {
    x("COMMIT"); cat(sprintf("APPLIED: stage 3 committed (%.0fs)\n", secs(t3)))
  }
  quit(save = "no", status = 0)
}

latest <- q("SELECT competition, max(game_year)::int AS gy FROM euroleague.final_schedule_mv GROUP BY 1 ORDER BY 1")
scope_games <- lapply(split(latest, latest$competition), function(r) {
  g <- q("SELECT game_id FROM euroleague.final_schedule_mv WHERE competition = $1 AND game_year = $2
            AND is_home AND has_won IS NOT NULL ORDER BY game_date, game_id", list(r$competition, r$gy))$game_id
  if (scope == "season") g else tail(g, 3)
})
ot <- q("SELECT competition, season::int AS gy FROM euroleague.schedule WHERE game_id = $1", list(OT_GAME))
if (ot$gy == latest$gy[latest$competition == ot$competition])
  scope_games[[ot$competition]] <- unique(c(scope_games[[ot$competition]], OT_GAME))
games <- unlist(scope_games, use.names = FALSE)
ga <- sprintf("'%s'::bigint[]", int_array(games))
cat("DRY RUN (rolls back) | scope:", scope, "|", length(games), "games\n")

x("BEGIN")
x("SET LOCAL statement_timeout = '30min'")
x("SET LOCAL work_mem = '256MB'")
for (tb in TABLES) x(sprintf("CREATE TEMP TABLE %s (LIKE euroleague.%s INCLUDING DEFAULTS) ON COMMIT DROP", tb, tb))
s <- temp_sql()
x(s$main); cat("loaded", MIGRATION, "on temporary objects\n")
t0 <- Sys.time()
x(sprintf("SELECT pg_temp.refresh_player_stats_actions_for_games(%s)", ga))
x(sprintf("SELECT pg_temp.refresh_default_clutch_player_for_games(%s)", ga))
x(sprintf("SELECT pg_temp.refresh_player_traditional_by_game_for_games(%s)", ga))
x(s$mv)
cat(sprintf("temporary per-game tables and season view for %d games (%.0fs)\n", length(games), secs(t0)))

# ---- the walk ----------------------------------------------------------------
key <- function(d) paste(d$action_id, d$player_id, d$kind)
miss <- 0; extra_moved <- 0; wdiff <- 0
for (g in games) {
  r <- q("SELECT * FROM basketball_test.player_rating_plays('euro', $1::int4)", list(g))
  w <- q("SELECT action_id, player_id, kind, wpa FROM basketball_test.player_wpa_plays('euro', $1::int4)
           WHERE line = 'player' AND kind NOT LIKE 'opponent %'", list(g))
  m <- match(key(w), key(r))
  miss <- miss + sum(is.na(m))
  wdiff <- max(wdiff, abs(r$wpa[m[!is.na(m)]] - w$wpa[!is.na(m)]), 0)
  extra <- setdiff(seq_len(nrow(r)), m)
  extra_moved <- extra_moved + sum(abs(r$wpa[extra]) >= 1e-12)
}
gate("same_walk euro", miss == 0 && extra_moved == 0 && wdiff < 1e-12,
     sprintf("%d games: %d WPA rows missing, %d extra rows that move win chance, largest wpa diff %.1e",
             length(games), miss, extra_moved, wdiff))
r <- q("SELECT * FROM basketball_test.player_rating_plays('euro', $1::int4)", list(OT_GAME))
gate("ot_finite euro", nrow(r) > 0 && all(is.finite(r$lev) & r$lev > 0 & is.finite(r$val)),
     sprintf("game %d: %d rows, %d bad leverage", OT_GAME, nrow(r), sum(!(is.finite(r$lev) & r$lev > 0))))

# ---- per-game counts -----------------------------------------------------------
cmp <- function(a, b) {   # largest difference per column between two (team_id, player_id) tables
  m <- merge(a, b, by = c("team_id", "player_id"), all = TRUE, suffixes = c(".a", ".b"))
  m[is.na(m)] <- 0
  d <- sapply(RATING_COLS, function(k) max(abs(m[[paste0(k, ".a")]] - m[[paste0(k, ".b")]]), 0))
  if (max(d) >= 1e-9) {
    k <- names(which.max(d)); i <- which.max(abs(m[[paste0(k, ".a")]] - m[[paste0(k, ".b")]]))
    cat(sprintf("     differs: %s team %s player %s: %s vs %s\n", k, m$team_id[i], m$player_id[i],
                m[[paste0(k, ".a")]][i], m[[paste0(k, ".b")]][i]))
  }
  max(d)
}
per_game <- q(sprintf("SELECT team_id, player_id, %s FROM pg_temp.player_traditional_by_game GROUP BY 1, 2", sum_cols))
from_acts <- q(sprintf("SELECT team_id, action_player_id AS player_id, %s FROM pg_temp.player_stats_action_context
                         WHERE action_player_id IS NOT NULL
                           AND (team_id, action_player_id) IN (SELECT team_id, player_id FROM pg_temp.player_traditional_by_game)
                         GROUP BY 1, 2", sum_cols))
gate("twin_game euro", cmp(per_game, from_acts) < 1e-9, "per-game table vs the action rows, per player")
orphan <- q("SELECT count(*) AS n, coalesce(sum(abs(val_raw)), 0) AS v FROM pg_temp.player_stats_action_context a
             WHERE (a.pf + a.fd + a.blka + a.used_poss > 0 OR a.val_abs > 0)
               AND (a.action_player_id IS NULL OR (a.team_id, a.action_player_id) NOT IN
                    (SELECT team_id, player_id FROM pg_temp.player_traditional_by_game))")
gate("no_orphan_counts euro", orphan$n == 0, sprintf("%d action rows with counts whose player has no per-game row (|value| %.2f)", orphan$n, orphan$v))
walk <- sum(vapply(games, function(g) q("SELECT coalesce(sum(val), 0)::float8 AS v FROM basketball_test.player_rating_plays('euro', $1::int4)", list(g))$v, numeric(1)))
tot <- q("SELECT (SELECT sum(val_raw) FROM pg_temp.player_traditional_by_game)::float8 AS g,
                 (SELECT sum(val_raw) FROM pg_temp.player_stats_action_context)::float8 AS a")
gate("credit_kept euro", abs(tot$g - walk) < 1e-6 && abs(tot$a - walk) < 1e-6,
     sprintf("walk %.4f, per-game table %.4f, action rows %.4f", walk, tot$g, tot$a))
# the standard window on the action rows is the one clutch_event_qualifies() keeps
wm <- q("WITH a AS (
           SELECT game_id, source_event_order, team_id FROM euroleague.action_team_context_actions atc
            WHERE atc.game_id = ANY($1::bigint[]) AND atc.type_lineup = 'offense'
              AND euroleague.clutch_event_qualifies(atc.period, atc.event_elapsed_seconds,
                    atc.own_team_score - CASE WHEN atc.event_team_id = atc.team_id THEN atc.points ELSE 0 END,
                    atc.opp_team_score - CASE WHEN atc.event_team_id = atc.opponent_team_id THEN atc.points ELSE 0 END,
                    5, 'all', 300, false)),
         b AS (
           SELECT game_id, source_event_order, team_id FROM pg_temp.player_stats_actions_by_game p
            WHERE p.type_lineup = 'offense' AND (p.is_overtime OR p.regulation_seconds_remaining <= 300)
              AND (p.is_overtime OR p.pre_abs_margin <= 5))
         SELECT (SELECT count(*) FROM a) AS n, (SELECT count(*) FROM (SELECT * FROM a EXCEPT SELECT * FROM b) z) AS only_a,
                (SELECT count(*) FROM (SELECT * FROM b EXCEPT SELECT * FROM a) z) AS only_b", list(int_array(games)))
gate("window_matches euro", wm$only_a == 0 && wm$only_b == 0,
     sprintf("%d rows in the standard window; %d only by clutch_event_qualifies, %d only by the action-row test", wm$n, wm$only_a, wm$only_b))
# PIR's parts and PIR itself against the official box score
bx <- q("SELECT t.game_id, t.player_id, t.pf, t.fd, t.blka,
                t.pts + t.reb + t.ast + t.stl + t.blk + t.fd - (t.fg2a + t.fg3a - t.fg2m - t.fg3m) - (t.fta - t.ftm)
                  - t.tov - t.blka - t.pf AS pir,
                coalesce((fr.boxscore_stats ->> 'FoulsCommited')::int, 0) AS b_pf,
                coalesce((fr.boxscore_stats ->> 'FoulsReceived')::int, 0) AS b_fd,
                coalesce((fr.boxscore_stats ->> 'BlocksAgainst')::int, 0) AS b_blka,
                coalesce((fr.boxscore_stats ->> 'Valuation')::int, 0) AS b_pir
           FROM pg_temp.player_traditional_by_game t
           JOIN euroleague.full_rosters fr ON fr.game_id = t.game_id AND fr.team_id = t.team_id AND fr.player_id = t.player_id")
bad <- with(bx, c(pf = sum(pf != b_pf), fd = sum(fd != b_fd), blka = sum(blka != b_blka), pir = sum(pir != b_pir)))
gate("pir_matches_box euro", nrow(bx) > 0 && all(bad <= 0.02 * nrow(bx)),
     sprintf("%d player-games; differ from the box score: pf %d, fd %d, blka %d, pir %d (at most 2%% allowed)",
             nrow(bx), bad[["pf"]], bad[["fd"]], bad[["blka"]], bad[["pir"]]))
if (any(bad > 0)) print(head(bx[with(bx, pf != b_pf | fd != b_fd | blka != b_blka | pir != b_pir), ], 8))

# the standard window fix (user 2026-12-25): against the live table, only
# reb, dreb, stl and blk move, and the rows that go are rows filed under a team
# the player was not on
OTHER <- c("pts", "oreb", "ast", "tov", "fg2m", "fg2a", "fg3m", "fg3a", "ftm", "fta", "player_ts_poss", "player_tov", "floor_possessions")
fx <- q(sprintf("
  WITH o AS (SELECT * FROM euroleague.default_clutch_player_totals_by_game WHERE game_id = ANY($1::bigint[])),
       n AS (SELECT * FROM pg_temp.default_clutch_player_totals_by_game)
  SELECT
    (SELECT count(*) FROM o JOIN n USING (game_id, team_id, player_id) WHERE %s) AS other_moved,
    (SELECT count(*) FROM o JOIN n USING (game_id, team_id, player_id)
      WHERE (o.reb, o.dreb, o.stl, o.blk) IS DISTINCT FROM (n.reb, n.dreb, n.stl, n.blk)) AS defence_moved,
    (SELECT count(*) FROM o JOIN n USING (game_id, team_id, player_id)
      WHERE n.reb < o.reb OR n.dreb < o.dreb OR n.stl < o.stl OR n.blk < o.blk) AS went_down,
    (SELECT count(*) FROM o WHERE NOT EXISTS (SELECT 1 FROM n WHERE n.game_id = o.game_id AND n.team_id = o.team_id AND n.player_id = o.player_id)
       AND EXISTS (SELECT 1 FROM euroleague.full_rosters fr WHERE fr.game_id = o.game_id AND fr.team_id = o.team_id AND fr.player_id = o.player_id)) AS own_rows_gone,
    (SELECT count(*) FROM o WHERE NOT EXISTS (SELECT 1 FROM n WHERE n.game_id = o.game_id AND n.team_id = o.team_id AND n.player_id = o.player_id)) AS rows_gone,
    (SELECT count(*) FROM n WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.game_id = n.game_id AND o.team_id = n.team_id AND o.player_id = n.player_id)
       AND (%s)) AS new_rows_with_other",
  paste(sprintf("o.%1$s IS DISTINCT FROM n.%1$s", OTHER), collapse = " OR "),
  paste(sprintf("n.%s <> 0", OTHER), collapse = " OR ")), list(int_array(games)))
gate("clutch_fix_scope euro", fx$other_moved == 0 && fx$went_down == 0 && fx$own_rows_gone == 0 && fx$new_rows_with_other == 0,
     sprintf("rows with reb/dreb/stl/blk changed %d (none lower), other columns changed %d, rows gone %d (%d of them the player's own team), new rows with other counts %d",
             fx$defence_moved, fx$other_moved, fx$rows_gone, fx$own_rows_gone, fx$new_rows_with_other))

# ---- readers, constants and the season view -------------------------------------
rel <- function(a, b) max(abs(unlist(a) - unlist(b)) / pmax(abs(unlist(b)), 1e-12))
for (i in seq_len(nrow(latest))) {
  comp <- latest$competition[i]; gy <- latest$gy[i]; tag <- paste(comp, gy)
  cst <- function(mm, mt, force) q("SELECT * FROM pg_temp.player_rating_constants($1::text, $2::int4, $3::int4, 'all', $4::int4, FALSE, $5::bool)",
                                   list(comp, gy, mm, mt, force))
  c0 <- cst(NA, NA, FALSE); c0f <- cst(NA, NA, TRUE); c5 <- cst(5L, 300L, FALSE); c5f <- cst(5L, 300L, TRUE)
  gate(paste("constants_branches", tag), all(is.finite(unlist(c(c0, c5)))) && rel(c0f, c0) < 1e-6 && rel(c5f, c5) < 1e-6,
       sprintf("no clutch k_val %.4f k_lev %.4f n %.4f u %.4f (action rows: largest relative gap %.1e); standard window gap %.1e",
               c0$k_val, c0$k_lev, c0$n, c0$u, rel(c0f, c0), rel(c5f, c5)))
  if (rel(c0f, c0) >= 1e-6 || rel(c5f, c5) >= 1e-6) { cat("     tables:\n"); print(rbind(c0, c5)); cat("     action rows:\n"); print(rbind(c0f, c5f)) }
  base <- "$1::text,$2::int4,NULL::date,NULL::date,$3::text,NULL::text,NULL::text,'all','all',NULL::text,NULL::int4,NULL::text"
  pg <- function(team = NA) q(sprintf("SELECT * FROM pg_temp.get_player_traditional_pergame(%s,NULL::int4,NULL::int4,NULL::int4)", base), list(comp, gy, team))
  sc <- function() q(sprintf("SELECT * FROM pg_temp.get_player_traditional_standard_clutch(%s,NULL::int4,NULL::int4,NULL::int4)", base), list(comp, gy, NA))
  cc <- function(mm, ms, mt) q(sprintf("SELECT * FROM pg_temp.get_player_traditional_custom_clutch(%s,$4::int4,$5::text,$6::int4,FALSE,NULL::int4,NULL::int4,NULL::int4)", base),
                               list(comp, gy, NA, mm, ms, mt))
  # the temporary tables hold the games in scope only: the readers' other games add rows with no rating
  inscope <- function(d) d[d$team_id %in% q("SELECT DISTINCT team_id FROM pg_temp.player_traditional_by_game")$team_id &
                            !(d$value == 0 & d$lev_value == 0 & d$pir == 0), ]
  s5 <- sc(); c5r <- cc(5L, "all", 300L)
  per <- sapply(c(RC, "pts", "reb", "dreb", "stl", "blk", "tov", "fga", "fta"), function(k) gap(s5, c5r, k)$gap)
  g <- gap(s5, c5r)
  gate(paste("paths_agree", tag), g$n > 5 && g$gap < 1e-9, sprintf("standard window: %d players, %d on one side, largest gap %.2g (%s)",
       g$n, g$only, g$gap, paste(sprintf("%s %.2g", names(per), per), collapse = ", ")))
  full <- pg()
  season <- q("SELECT * FROM pg_temp.player_traditional_stats_mv WHERE competition = $1 AND game_year = $2", list(comp, gy))
  g <- gap(season, full, if (scope == "season") RC else c("value", "lev_value"))
  gate(paste("season_equals_filtered", tag), g$n > 20 && g$gap < 1e-9,
       sprintf("%d players, %d on one side, largest gap %.2g%s", g$n, g$only, g$gap, if (scope == "season") "" else " (PIR compared on a season run)"))
  cen <- function(tb, poss, mm, mt) q(sprintf("
    SELECT abs(sum(rf.value)) / sum(abs(rf.value)) AS v, abs(sum(rf.lev_value)) / sum(abs(rf.lev_value)) AS l
    FROM (SELECT t.team_id, t.player_id, sum(t.val_raw) AS v, sum(t.lev_raw) AS l,
                 sum(t.used_poss)::int4 AS u, sum(t.%s)::int4 AS p
            FROM pg_temp.%s t JOIN euroleague.schedule s ON s.game_id = t.game_id
           WHERE s.competition = $1 AND s.season = $2 GROUP BY 1, 2) x
    CROSS JOIN pg_temp.player_rating_constants($1::text, $2::int4, $3::int4, 'all', $4::int4) c
    CROSS JOIN LATERAL basketball_test.player_rating_finish(x.v, x.l, x.u, x.p, c.k_val, c.k_lev, c.n, c.u) rf",
    poss, tb), list(comp, gy, mm, mt))
  c_all <- cen("player_traditional_by_game", "poss_on_floor", NA, NA)
  c_std <- cen("default_clutch_player_totals_by_game", "floor_possessions", 5L, 300L)
  gate(paste("centred", tag), max(unlist(c(c_all, c_std))) < 1e-9,
       sprintf("|sum| / sum|x|: value %.1e lev %.1e; standard window value %.1e lev %.1e", c_all$v, c_all$l, c_std$v, c_std$l))
  team <- inscope(full)$team_id[1]
  g <- gap(pg(as.character(team)), full[full$team_id == team, ])
  gate(paste("filters_keep_constants", tag), g$n > 5 && g$gap < 1e-9, sprintf("team %s: %d players, largest gap %.2g", team, g$n, g$gap))
  ew <- tryCatch(cc(0L, "tied", 0L), error = function(e) e)
  gate(paste("empty_window", tag), !inherits(ew, "error"),
       if (inherits(ew, "error")) conditionMessage(ew) else sprintf("%d rows, %d with a value", nrow(ew), sum(!is.na(ew$value))))
  dump[[tag]] <- list(pergame = full, standard = s5, custom_5_300 = c5r, custom_3_120 = cc(3L, "all", 120L),
                      season = season, constants = rbind(c0, c5))
  top <- inscope(full); top <- top[order(-top$value), c("Player", "gp", "pir", "value", "lev_value")]
  cat("     top value,", tag, ":\n"); print(head(top, 5), row.names = FALSE)
}

dump$tables <- lapply(stats::setNames(c("player_traditional_by_game", "default_clutch_player_totals_by_game", "player_stats_action_context"),
                                      c("per_game", "clutch", "actions")), function(tb)
  q(sprintf("SELECT * FROM pg_temp.%s ORDER BY 1, 2, 3", tb)))
if (nzchar(dump_path)) { saveRDS(dump, dump_path); cat("saved outputs to", dump_path, "\n") }
x("ROLLBACK")
if (length(failed)) stop("FAILED: ", paste(failed, collapse = ", "))
cat("all gates ok; rolled back\n")
