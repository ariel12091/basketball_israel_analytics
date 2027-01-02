# Player Stats counts (docs/shared_definitions.md, "Player counts from plays"):
# sql/migrations/2027-01-02_player_counts.sql with its functions, and
# euroleague/sql/077_player_counts.sql.
#
# Dry run by default: every new table, function and the EuroLeague season view
# is built in pg_temp, so nothing live is written or locked. --apply with
# CONFIRM_PLAYER_COUNTS=1 writes (only on the user's word "apply").
# COUNTS_LEAGUE: il or euro (run the two side by side). COUNTS_GAMES: how many
# of the latest games a dry run fills (default 60 EuroLeague, all Israeli ones
# of the current season).

args <- commandArgs(TRUE)
apply_mode <- "--apply" %in% args
if (apply_mode && !identical(Sys.getenv("CONFIRM_PLAYER_COUNTS"), "1")) stop("--apply needs CONFIRM_PLAYER_COUNTS=1")
lg <- Sys.getenv("COUNTS_LEAGUE", "il"); stopifnot(lg %in% c("il", "euro"))
il <- lg == "il"
sch <- if (il) "basketball_test" else "euroleague"

readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
                 user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
rd <- function(f) paste(readLines(f, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
secs <- function(t0) as.numeric(difftime(Sys.time(), t0, units = "secs"))
arr <- function(v) sprintf("'{%s}'::%s[]", paste(v, collapse = ","), if (il) "int4" else "bigint")
failed <- character()
gate <- function(name, ok, detail = "") {
  cat(sprintf("%-4s %-34s %s\n", if (isTRUE(ok)) "ok" else "FAIL", name, detail))
  if (!isTRUE(ok)) failed <<- c(failed, name)
}
x("SET statement_timeout = '90s'"); x("SET lock_timeout = '10s'")

NEW <- c("ts_att", "pf", "fd", "tov_live", "fgm_ast", "starts", "dbl_dbl", "dunks", "plus_minus")
TABLES <- c("player_play_tags", "player_game_counts")
READERS <- if (il) c("get_player_traditional_from_games", "get_player_traditional_custom_clutch") else
  c("get_player_traditional_pergame", "get_player_traditional_standard_clutch", "get_player_traditional_custom_clutch")
FILL <- "refresh_player_game_counts_for_games"
IL_MIG <- "sql/migrations/2027-01-02_player_counts.sql"
ilf <- function(n) sprintf("sql/functions/%s.sql", n)
IL_LATE <- c(READERS, "compute_player_traditional_stats", "refresh_player_stats_actions_for_games")

# 077 in parts: tables and the fill; the per-game refresh and readers; the view.
if (!il) {
  s <- rd("euroleague/sql/077_player_counts.sql")
  a <- regexpr("CREATE OR REPLACE FUNCTION euroleague.refresh_player_traditional_by_game_for_games", s, fixed = TRUE)
  b <- regexpr("-- The three readers:", s, fixed = TRUE)
  m <- regexpr("DROP MATERIALIZED VIEW IF EXISTS", s, fixed = TRUE)
  stopifnot(a > 0, b > a, m > b)
  P <- list(fill = substr(s, 1, a - 1), refresh = substr(s, a, b - 1), readers = substr(s, b, m - 1), mv = substr(s, m, nchar(s)))
}
temp <- function(sql, names) {
  sql <- paste(grep("^(GRANT|REVOKE|ALTER TABLE) ", strsplit(sql, "\n")[[1]], value = TRUE, invert = TRUE), collapse = "\n")
  for (n in names) sql <- gsub(sprintf("%s\\.%s(?![A-Za-z0-9_])", sch, n), paste0("pg_temp.", n), sql, perl = TRUE)
  sql
}

latest <- as.integer(Sys.getenv("COUNTS_SEASON", "0"))
if (latest == 0) latest <- q(sprintf("SELECT max(game_year) AS y FROM %s.final_schedule_mv WHERE has_won IS NOT NULL", sch))$y
COMP <- Sys.getenv("COUNTS_COMP", "E")  # EuroLeague only: E or U
games_of <- function() if (il)
  q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home AND has_won IS NOT NULL AND game_year = $1 ORDER BY game_date, game_id", list(latest))$game_id else
  q("SELECT game_id FROM euroleague.final_schedule_mv WHERE is_home AND has_won IS NOT NULL AND game_year = $1 AND competition = $2 ORDER BY game_date, game_id", list(latest, COMP))$game_id

# One reader call; `where` is the schema the function lives in.
call <- function(where, fn, last = NA, mm = NA, mt = NA, team = NA, off_min = NA) {
  head <- list(latest, NA, NA, team, NA, NA, "all", "all", "all", NA, "net")
  ty <- c("int4", "date", "date", rep("text", 6), "int4", "text")
  clutch <- list(mm, "all", mt, FALSE); cty <- c("int4", "text", "int4", "bool")
  if (!il) { head <- c(list(COMP), head); ty <- c("text", ty) }
  has_clutch <- il || grepl("custom", fn)
  p <- c(head, if (has_clutch) clutch, list(NA, NA, last)); ty <- c(ty, if (has_clutch) cty, rep("int4", 3))
  if (!is.na(off_min)) { p <- c(p, list(off_min, NA, NA, NA)); ty <- c(ty, rep("int4", 4)) }
  q(sprintf("SELECT * FROM %s.%s(%s)", where, fn, paste(sprintf("$%d::%s", seq_along(ty), ty), collapse = ",")), p)
}
ord <- function(d) { d <- d[order(d$team_id, d$player_id), , drop = FALSE]; rownames(d) <- NULL; d }
same <- function(a, b, cols) {
  a <- ord(a)[cols]; b <- ord(b)[cols]
  if (nrow(a) != nrow(b)) return(sprintf("rows %d vs %d", nrow(a), nrow(b)))
  for (k in cols) {
    u <- a[[k]]; v <- b[[k]]
    bad <- if (is.numeric(u) && is.numeric(v)) (is.na(u) != is.na(v)) | (!is.na(u) & !is.na(v) & abs(u - v) > 1e-9) else
      !mapply(identical, as.character(u), as.character(v))
    if (any(bad)) return(sprintf("%s differs in %d rows (%s vs %s)", k, sum(bad), u[which(bad)[1]], v[which(bad)[1]]))
  }
  ""
}
eq_gate <- function(name, a, b, cols) { r <- same(a, b, cols); gate(name, r == "" && nrow(a) > 0, if (r == "") sprintf("%d rows", nrow(a)) else r) }

# Checks on the filled counts, against the plays and the schedule.
# 178 and 62452: the feed's lineups do not hold five players for part of the game.
BROKEN_LINEUPS <- if (il) c(178, 62452) else numeric(0)
count_gates <- function(where, ids) {
  ga <- arr(ids)
  # the margin of the plays, not the schedule's: a few games' play-by-play is
  # short of the official score
  margin <- if (il) "SELECT game_id, team_id, sum(CASE type_lineup WHEN 'offense' THEN team_score ELSE -team_score END) AS m FROM basketball_test.df_pts_poss_lineups_longer_mv
      WHERE type_lineup IN ('offense','defense') AND game_id = ANY(%s) GROUP BY 1, 2" else
    "SELECT game_id, team_id, sum(CASE WHEN event_team_id = team_id THEN points ELSE -points END) AS m FROM euroleague.action_team_context_actions WHERE points > 0 AND game_id = ANY(%s) GROUP BY 1, 2"
  d <- q(sprintf(paste0("SELECT t.*, p.m FROM (SELECT game_id, team_id, sum(plus_minus) s, count(*) FILTER (WHERE is_starter) st FROM %s.player_game_counts
      WHERE game_id = ANY(%s) GROUP BY 1, 2) t LEFT JOIN (", margin, ") p USING (game_id, team_id)"), where, ga, ga))
  bad <- d[is.na(d$m) | d$s != 5 * d$m, ]
  pm <- list(n = nrow(d), ok = nrow(d) - nrow(bad), five = sum(d$st == 5))
  gate("plus_minus = 5 x play margin", pm$n == 2 * length(ids) && all(bad$game_id %in% BROKEN_LINEUPS),
       sprintf("%d of %d team-games%s", pm$ok, pm$n, if (nrow(bad)) paste("; not:", paste(unique(bad$game_id), collapse = ", ")) else ""))
  gate("five starters", all(d$st <= 5) && pm$five >= 0.95 * pm$n, sprintf("%d of %d team-games", pm$five, pm$n))
  tg <- q(sprintf("SELECT count(*) FILTER (WHERE tov_live) AS live, count(*) FILTER (WHERE fgm_ast) AS ast, count(*) FILTER (WHERE tov_live AND fgm_ast) AS both_
                   FROM %s.player_play_tags WHERE game_id = ANY(%s)", where, ga))
  # a turnover charged to the team (an 8-second violation) belongs to no player
  team_tov <- if (il) q(sprintf("SELECT count(DISTINCT (t.game_id, t.action_id)) AS n FROM %s.player_play_tags t JOIN basketball_test.df_pts_poss_lineups_longer_mv d
      ON d.game_id = t.game_id AND d.id = t.action_id AND d.type_lineup = 'offense'
      WHERE t.game_id = ANY(%s) AND t.tov_live AND COALESCE(d.player_id, 0) <= 0", where, ga))$n else 0
  ct <- q(sprintf("SELECT sum(tov_live) AS live, sum(fgm_ast) AS ast FROM %s.player_game_counts WHERE game_id = ANY(%s)", where, ga))
  gate("every tag reaches a player", tg$live == ct$live + team_tov && tg$ast == ct$ast && tg$both_ == 0,
       sprintf("live turnovers %d + %d team = %d, assisted baskets %d/%d", ct$live, team_tov, tg$live, ct$ast, tg$ast))
}

if (!apply_mode) {
  t0 <- Sys.time(); tn <- "pg_temp"
  ids <- games_of(); ids <- ids[ids %in% q(sprintf("SELECT DISTINCT game_id FROM %s.player_stats_actions_by_game", sch))$game_id]; n <- as.integer(Sys.getenv("COUNTS_GAMES", if (il) "9999" else "60")); ids <- utils::tail(ids, n)
  if (il) {
    mig <- sub("-- The readers run as app_readonly.*$", "", rd(IL_MIG))
    x(temp(mig, TABLES)); x(temp(rd(ilf(FILL)), c(TABLES, FILL)))
    for (f in c(READERS, "compute_player_traditional_stats")) x(temp(rd(ilf(f)), c(TABLES, f)))
  } else {
    x(temp(P$fill, c(TABLES, FILL))); x(temp(P$readers, c(TABLES, READERS)))
  }
  t1 <- Sys.time()
  for (b in split(ids, ceiling(seq_along(ids) / 30))) q(sprintf("SELECT pg_temp.%s(%s)", FILL, arr(b)))
  cat(sprintf("filled %d games in %.0fs\n", length(ids), secs(t1)))
  count_gates(tn, ids)
  if (il) {
    d <- q(sprintf("SELECT (SELECT sum(dunks) FROM pg_temp.player_game_counts) AS a, (SELECT count(DISTINCT (game_id, id)) FROM basketball_test.df_pts_poss_lineups_longer_mv
                    WHERE game_id = ANY(%s) AND type = 'shot' AND parameters_made = 'made' AND parameters_type IN ('dunk','allyhoop')) AS b", arr(ids)))
    gate("dunks", d$a == d$b, sprintf("%d / %d", d$a, d$b))
  }
  # Every column the readers had is unchanged.
  timed <- function(...) { t <- Sys.time(); r <- call(...); attr(r, "s") <- secs(t); r }
  cases <- if (il) list(list("get_player_traditional_from_games"), list("get_player_traditional_from_games", last = 5L),
      list("get_player_traditional_from_games", mm = 5L, mt = 300L), list("get_player_traditional_custom_clutch", mm = 5L, mt = 300L),
      list("get_player_traditional_custom_clutch", mm = 3L, mt = 120L), list("get_player_traditional_custom_clutch", off_min = 3L)) else
    list(list("get_player_traditional_pergame"), list("get_player_traditional_pergame", last = 3L),
      list("get_player_traditional_standard_clutch"), list("get_player_traditional_custom_clutch", mm = 5L, mt = 300L),
      list("get_player_traditional_custom_clutch", mm = 3L, mt = 120L))
  res <- list()
  for (i in seq_along(cases)) {
    a <- do.call(timed, c(list(sch), cases[[i]])); b <- do.call(timed, c(list(tn), cases[[i]])); res[[i]] <- b
    r <- same(a, b, intersect(names(a), setdiff(names(b), NEW)))
    gate(sprintf("unchanged columns, case %d", i), r == "" && nrow(a) > 0 && all(NEW %in% names(b)),
         sprintf("%s %d rows, %.1fs -> %.1fs %s", cases[[i]][[1]], nrow(a), attr(a, "s"), attr(b, "s"), r))
  }
  std <- c("ts_att", "pf", "fd", "tov_live", "fgm_ast")
  # the two readers keep different zero rows in EuroLeague: compare shared players
  k <- function(d) paste(d$team_id, d$player_id); both <- intersect(k(res[[3]]), k(res[[4]]))
  eq_gate("standard window = custom 5/5:00", res[[3]][k(res[[3]]) %in% both, ], res[[4]][k(res[[4]]) %in% both, ], std)
  gate("whole-game counts blank in clutch", all(is.na(unlist(res[[3]][c("starts", "dbl_dbl", "dunks", "plus_minus")])),
                                              is.na(unlist(res[[4]][c("starts", "dbl_dbl", "dunks", "plus_minus")]))))
  for (i in seq_along(res)) { r <- res[[i]]
    gate(sprintf("parts fit wholes, case %d", i), all(r$tov_live <= r$tov & r$fgm_ast <= r$fgm & r$ts_att >= r$fga), "") }
  ts <- with(res[[1]], ifelse(ts_att > 0, 100 * pts / (2 * ts_att), NA))
  gate("ts_att rebuilds TS%", all(abs(ts - res[[1]]$ts) < 0.0501 | is.na(ts)), "")
  # The season table equals the unfiltered reader.
  if (il) {
    se <- q("SELECT * FROM pg_temp.compute_player_traditional_stats(ARRAY[$1::int4])", list(latest))
    live <- q("SELECT * FROM basketball_test.player_traditional_stats_mv WHERE game_year = $1", list(latest))
    win <- q("SELECT * FROM pg_temp.get_player_traditional_from_games($1::int4, basketball_test.season_start_date($1::int4))", list(latest))
  } else {
    mv <- paste(grep("^(CREATE (UNIQUE )?INDEX|GRANT|DROP) ?", strsplit(P$mv, "\n")[[1]], value = TRUE, invert = TRUE), collapse = "\n")
    mv <- sub("CREATE MATERIALIZED VIEW euroleague.player_traditional_stats_mv AS", "CREATE TEMP TABLE season_new AS", temp(mv, TABLES), fixed = TRUE)
    t2 <- Sys.time(); x(mv); cat(sprintf("season view built in %.0fs\n", secs(t2)))
    se <- q("SELECT * FROM pg_temp.season_new WHERE competition = $2 AND game_year = $1", list(latest, COMP))
    live <- q("SELECT * FROM euroleague.player_traditional_stats_mv WHERE competition = $2 AND game_year = $1", list(latest, COMP))
    win <- res[[1]]
  }
  eq_gate("season table: old columns unchanged", live, se, setdiff(names(live), NEW))
  kk <- intersect(k(se), k(win))
  eq_gate("season table = unfiltered reader", se[k(se) %in% kk, ], win[k(win) %in% kk, ], NEW)
  # The nightly path: the changed refresh function fills the counts itself.
  g3 <- utils::tail(ids, 3)
  tb <- if (il) "player_stats_actions_by_game" else "player_traditional_by_game"
  rf <- sprintf("refresh_%s", if (il) "player_stats_actions_for_games" else "player_traditional_by_game_for_games")
  before <- q(sprintf("SELECT * FROM pg_temp.player_game_counts WHERE game_id = ANY(%s) ORDER BY game_id, team_id, player_id", arr(g3)))
  x(sprintf("CREATE TEMP TABLE %s AS SELECT * FROM %s.%s WHERE game_id = ANY(%s)", tb, sch, tb, arr(g3)))
  x(temp(if (il) rd(ilf(rf)) else P$refresh, c(TABLES, FILL, rf, tb)))
  x("DELETE FROM pg_temp.player_game_counts"); q(sprintf("SELECT pg_temp.%s(%s)", rf, arr(g3)))
  after <- q("SELECT * FROM pg_temp.player_game_counts ORDER BY game_id, team_id, player_id")
  gate("nightly refresh fills the counts", nrow(before) > 0 && isTRUE(all.equal(before, after)), sprintf("%d rows", nrow(after)))
  cat(sprintf("%s dry run: %.0fs, %s\n", lg, secs(t0), if (length(failed)) paste("FAILED:", paste(failed, collapse = "; ")) else "all gates ok"))
  top <- utils::head(res[[1]][order(-res[[1]]$pts), ], 6)
  print(top[c(if (il) "player_name" else "Player", "gp", "pts", "tov", NEW)], row.names = FALSE)
  quit(save = "no", status = length(failed) > 0)
}

# ---- apply ---------------------------------------------------------------------
# Every stage commits on its own and the script can be run again after a stop.
#  1  the two empty tables and the fill function;
#  2  the fill, 30 games per transaction, each batch gated; nothing reads it yet;
#  3  the readers, the nightly refresh and the season table (Israeli) or view
#     (EuroLeague), gated against the old output before COMMIT.
busy <- if (il) 0 else q("SELECT count(*) AS n FROM euroleague.load_runs WHERE status = 'running' AND started_at > now() - interval '6 hours'")$n
if (busy > 0) stop("a EuroLeague load is running: try again after it finishes")
txn <- function(expr) { x("BEGIN"); x("SET LOCAL lock_timeout = '10s'"); ok <- FALSE
  on.exit(if (!ok) x("ROLLBACK")); force(expr); if (length(failed)) stop("rolled back: ", paste(failed, collapse = "; ")); x("COMMIT"); ok <- TRUE }
FN_IL <- "REVOKE ALL ON FUNCTION basketball_test.%s FROM PUBLIC; GRANT EXECUTE ON FUNCTION basketball_test.%s TO %s;"
sig <- function(f) q("SELECT p.oid::regprocedure::text AS s FROM pg_proc p WHERE p.pronamespace = $1::regnamespace AND p.proname = $2", list(sch, f))$s
grant_il <- function(f, to) for (s in sig(f)) { s <- sub("^basketball_test\\.", "", s); x(sprintf(FN_IL, s, s, to)) }

txn({ if (il) { x(rd(IL_MIG)); x(rd(ilf(FILL))); grant_il(FILL, "service_role") } else x(P$fill) })
cat("stage 1: tables and fill function committed\n")

all_ids <- q(sprintf("SELECT DISTINCT game_id FROM %s.player_stats_actions_by_game ORDER BY 1", sch))$game_id
todo <- setdiff(all_ids, q(sprintf("SELECT DISTINCT game_id FROM %s.player_game_counts", sch))$game_id)
t1 <- Sys.time()
for (b in split(todo, ceiling(seq_along(todo) / 30))) txn({ q(sprintf("SELECT %s.%s(%s)", sch, FILL, arr(b))) })
x(sprintf("ANALYZE %s.player_play_tags", sch)); x(sprintf("ANALYZE %s.player_game_counts", sch))
cat(sprintf("stage 2: %d of %d games filled (%.0fs)\n", length(todo), length(all_ids), secs(t1)))
have <- q(sprintf("SELECT DISTINCT game_id FROM %s.player_game_counts", sch))$game_id
gate("every game filled", setequal(have, all_ids), sprintf("%d of %d", length(intersect(have, all_ids)), length(all_ids)))
count_gates(sch, all_ids)
if (length(failed)) stop("stage 2 gates failed; nothing reads these tables yet: ", paste(failed, collapse = "; "))

t3 <- Sys.time()
old_cols <- setdiff(names(q(sprintf("SELECT * FROM %s.player_traditional_stats_mv LIMIT 0", sch))), NEW)
cols <- paste(sprintf('"%s"', old_cols), collapse = ", ")
txn({
  x("SET LOCAL statement_timeout = '5min'")
  x(sprintf("CREATE TEMP TABLE old_season ON COMMIT DROP AS SELECT %s FROM %s.player_traditional_stats_mv", cols, sch))
  if (il) {
    for (f in IL_LATE) x(rd(ilf(f)))
    for (f in READERS) grant_il(f, "app_readonly, service_role")
    for (f in setdiff(IL_LATE, READERS)) grant_il(f, "service_role")
    x(paste("ALTER TABLE basketball_test.player_traditional_stats_mv", paste(sprintf("ADD COLUMN IF NOT EXISTS %s integer", NEW), collapse = ", ")))
    q("SELECT basketball_test.refresh_player_traditional_stats_for_games(NULL)")
  } else { x(P$refresh); x(P$readers); x(P$mv) }
  n_of <- function(a, b) q(sprintf("SELECT count(*) AS n FROM (SELECT %1$s FROM %2$s EXCEPT ALL SELECT %1$s FROM %3$s) z", cols, a, b))$n
  live <- paste0(sch, ".player_traditional_stats_mv")
  gate("season table: old columns unchanged", n_of("old_season", live) == 0 && n_of(live, "old_season") == 0)
  g <- q(sprintf("SELECT count(*) AS n, sum((tov_live IS NULL OR plus_minus IS NULL)::int) AS empty FROM %s", live))
  gate("season table: counts filled", g$n > 0 && g$empty == 0, sprintf("%d rows, %d empty", g$n, g$empty))
  pr <- q("SELECT p.proname, has_function_privilege('app_readonly', p.oid, 'EXECUTE') AS app, EXISTS (SELECT 1 FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a WHERE a.grantee = 0) AS pub
           FROM pg_proc p WHERE p.pronamespace = $1::regnamespace AND p.proname = ANY(string_to_array($2, ','))", list(sch, paste(c(READERS, FILL), collapse = ",")))
  gate("grants: readers only", all(pr$app == (pr$proname %in% READERS)) && !any(pr$pub))
  gate("grants: season table", q(sprintf("SELECT has_table_privilege('app_readonly', '%s', 'SELECT') AS ok", live))$ok)
})
cat(sprintf("APPLIED %s: readers and season table committed (%.0fs)\n", lg, secs(t3)))
