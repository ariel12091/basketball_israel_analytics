# The Israeli season starts at its first regular-season game (user,
# 2026-12-23): "I mostly don't want the winner cup (pre season) to interfere
# with the overall data. Everything after the start of the season is fair
# game." By date, so a Winner Cup game played after the start counts (game
# 673, 2026-11-09). Owner: basketball_test.season_starts and
# season_start_date() (sql/functions/season_starts.sql); contract:
# docs/shared_definitions.md, Date range and D22.
#
#   Rscript scripts/apply_season_start.R [season]     (default 2027)
#
# Dry run by default, for ONE season, in two short REPEATABLE READ
# transactions that are rolled back, at the server's default work_mem
# (docs/sql_query_rules.md rule 11):
#
#   A. season tables -- installs the owner and the new refresh functions,
#      refreshes that season's rows, builds the two team views' new rows into
#      temporary tables (a REFRESH would lock the live view for the whole
#      transaction), and compares each with its filtered reader called on the
#      season window (season start .. 1 July), as the nightly R10 pins do.
#   B. lineups -- refreshes that season's lineup groups and compares each
#      lineup reader's season shortcut with its filtered path on the same
#      window (copies of the new readers in pg_temp; the live ones are not
#      touched).
#
# CONFIRM_SEASON_START=1 then applies, only if every gate passed and no
# GitHub workflow is running:
#   1. one transaction: the owner (view + function, granted to app_readonly),
#      the refresh functions, and the two team views rebuilt with their grants
#      put back (refused if anything depends on them or a grant changed);
#   2. every season's tables refreshed, newest first, one transaction per
#      refresh, 15 s between seasons; the lineup refresh deletes the groups
#      that played only in the pre-season;
#   3. one transaction: the two lineup readers (CREATE OR REPLACE bodies only:
#      their file also drops old signatures, which would wipe grants);
#   4. the data-version marker advanced, so cached pages are rebuilt;
#   5. read-only checks: grants, and no pre-season game left in a season table.
# The readers go last so their season shortcut never meets a table that still
# holds the pre-season. The web's default window moves when its PR deploys:
# merge it right after this runs.
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
args <- commandArgs(trailingOnly = TRUE)
season <- if (length(args)) as.integer(args[[1]]) else 2027L
stopifnot(!is.na(season), season >= 2020L, season <= 2040L)
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }
timed <- function(label, sql) {
  t0 <- Sys.time(); run(sql)
  cat(sprintf("       %-58s %6.1f s\n", label, as.numeric(difftime(Sys.time(), t0, units = "secs"))))
}
read_sql <- function(f) gsub("\r", "", paste(readLines(f, warn = FALSE, encoding = "UTF-8"), collapse = "\n"))
S <- "basketball_test"

# A materialized view file -> a temporary table holding the new definition's rows.
view_as_temp <- function(file, view, temp) {
  s <- read_sql(file)
  s <- sub(sprintf("CREATE MATERIALIZED VIEW %s.%s\\s*\\nTABLESPACE pg_default\\s*\\nAS", S, view),
           sprintf("CREATE TEMP TABLE %s AS", temp), s)
  stopifnot(grepl(sprintf("CREATE TEMP TABLE %s AS", temp), s, fixed = TRUE))
  sub("\\nWITH DATA;.*$", ";", s)
}
# A function file -> a pg_temp copy of one of its functions.
temp_copy <- function(file, fn) {
  s <- read_sql(file)
  start <- regexpr(sprintf("CREATE OR REPLACE FUNCTION %s.%s(", S, fn), s, fixed = TRUE)
  stopifnot(start > 0)
  s <- substring(s, start)
  end <- regexpr("\n\\$function\\$;?", s)
  s <- substring(s, 1, end + attr(end, "match.length") - 1)
  s <- sub(sprintf("CREATE OR REPLACE FUNCTION %s.%s(", S, fn), sprintf("CREATE FUNCTION pg_temp.%s(", fn), s, fixed = TRUE)
  if (!grepl(";$", s)) s <- paste0(s, ";")
  s
}

# Compare two result sets on their key. Returns the columns that differ (max
# absolute difference) and the keys found on one side only.
cmp <- function(a, b, key, label, skip = character(0), tol = 1e-9, show = TRUE) {
  ka <- do.call(paste, c(a[key], sep = "|")); kb <- do.call(paste, c(b[key], sep = "|"))
  both <- intersect(ka, kb)
  x <- a[match(both, ka), , drop = FALSE]; y <- b[match(both, kb), , drop = FALSE]
  cols <- setdiff(intersect(names(a), names(b)), c(key, "game_year", "Year", skip))
  cols <- Filter(function(cc) is.numeric(x[[cc]]) && is.numeric(y[[cc]]), cols)
  gap <- vapply(cols, function(cc) {
    u <- x[[cc]]; v <- y[[cc]]
    if (any(is.na(u) != is.na(v))) return(Inf)
    if (all(is.na(u))) 0 else max(abs(u - v), na.rm = TRUE)
  }, numeric(1))
  bad <- gap[gap > tol]
  if (show) cat(sprintf("       %-44s matched %5d, only first %d, only second %d, %d of %d columns differ%s\n",
    label, length(both), length(setdiff(ka, kb)), length(setdiff(kb, ka)), length(bad), length(gap),
    if (length(bad)) paste0(": ", paste(sprintf("%s %.4g", names(bad), bad), collapse = ", ")) else ""))
  invisible(list(bad = bad, gap = gap, only_a = setdiff(ka, kb), only_b = setdiff(kb, ka), matched = length(both)))
}

cat(sprintf("== Season start, dry run on %d (nothing is written)\n", season))
cat("   Running ETL / load workflows must be checked by the caller before this runs.\n")

OWNER <- read_sql("sql/functions/season_starts.sql")
FUNCTION_FILES <- c(
  "sql/functions/refresh_onoff_default_for_games.sql",
  "sql/functions/refresh_player_advanced_stats_for_games.sql",
  "sql/functions/compute_player_traditional_stats.sql",
  "sql/functions/refresh_team_ratings_preset_cache_for_games.sql",
  "sql/functions/refresh_sub_lineups_incremental.sql"
)

begin <- function() {
  run("BEGIN ISOLATION LEVEL REPEATABLE READ")
  run("SET LOCAL statement_timeout = '300s'")
  run("SET LOCAL idle_in_transaction_session_timeout = '120s'")
  run(sprintf("SET LOCAL search_path = %s, public", S))
  run(OWNER)
}

# ---- A. Season tables --------------------------------------------------------
tryCatch({
  begin()
  st <- q("SELECT %s.season_start_date(%d)::text AS d", S, season)$d
  win_start <- st; win_end <- sprintf("%d-07-01", season)
  games <- q("SELECT array_agg(game_id ORDER BY game_id)::text AS g, count(*) AS n,
                     count(*) FILTER (WHERE game_date < '%s') AS pre
                FROM %s.schedule WHERE game_year = %d", st, S, season)
  cat(sprintf("   season start %s; %d games, %d before it (left out)\n", st, games$n, games$pre))
  ids <- sprintf("'%s'::int4[]", games$g)

  # The live rows, before.
  run(sprintf("CREATE TEMP TABLE old_trad AS SELECT * FROM %s.player_traditional_stats_mv WHERE game_year = %d", S, season))
  run(sprintf("CREATE TEMP TABLE old_onoff AS SELECT * FROM %s.onoff_default_mv WHERE \"Year\" = %d", S, season))
  run(sprintf("CREATE TEMP TABLE old_ppp AS SELECT * FROM %s.team_ppp_ratings_mv WHERE game_year = %d", S, season))

  for (f in FUNCTION_FILES) run(read_sql(f))
  timed("refresh_onoff_default_for_games", sprintf("SELECT %s.refresh_onoff_default_for_games(%s)", S, ids))
  timed("refresh_player_advanced_stats_for_games", sprintf("SELECT %s.refresh_player_advanced_stats_for_games(%s)", S, ids))
  timed("refresh_player_traditional_stats_for_games", sprintf("SELECT %s.refresh_player_traditional_stats_for_games(%s)", S, ids))
  timed("refresh_team_ratings_preset_cache_for_games", sprintf("SELECT %s.refresh_team_ratings_preset_cache_for_games(%s)", S, ids))
  timed("team_ppp_ratings_mv (new rows)", view_as_temp("sql/materialized_views/team_ppp_ratings_mv.sql", "team_ppp_ratings_mv", "new_ppp"))
  timed("team_four_factors_mv (new rows)", view_as_temp("sql/materialized_views/team_four_factors_mv.sql", "team_four_factors_mv", "new_ff"))

  W <- sprintf("'%s'::date, '%s'::date", win_start, win_end)
  cat("-- season table vs its filtered reader on the season window\n")
  trad <- q("SELECT * FROM %s.player_traditional_stats_mv WHERE game_year = %d", S, season)
  g <- cmp(trad, q("SELECT * FROM %s.get_player_traditional_from_games(%d, %s)", S, season, W),
           c("team_id", "player_id"), "Player Stats")
  gate(!length(g$bad) && !length(g$only_a) && !length(g$only_b), "Player Stats season rows = reader")

  adv <- q("SELECT * FROM %s.player_advanced_stats_mv WHERE game_year = %d", S, season)
  none <- function(d) { for (k in grep("_poss$", names(d), value = TRUE)) d[[k]][is.na(d[[k]])] <- 0; d }
  for (fn in c("four_factors_compute", "four_factors_dashboard_compute")) {
    g <- cmp(none(adv), none(q("SELECT * FROM %s.%s(%d, %s)", S, fn, season, W)), c("team_id", "player_id"), fn)
    gate(!length(g$bad) && !length(g$only_a) && !length(g$only_b), paste("On/Off Four Factors =", fn))
  }

  onoff <- q("SELECT * FROM %s.onoff_default_mv WHERE \"Year\" = %d", S, season)
  reader <- q("SELECT * FROM %s.onoff_compute('%s'::date, '%s'::date, NULL::text, 0, 0, -1e9, '%d')", S, win_start, win_end, season)
  sampled <- function(x) x[x[["ON Poss"]] >= 20 & x[["OFF Poss"]] >= 20, ]
  g <- cmp(sampled(onoff), sampled(reader), c("team_id", "player_id"), "On/Off Summary (20+ poss both sides)")
  exact <- g$gap[!grepl("^pr_", names(g$gap)) & names(g$gap) != "minutes"]
  # As test-player-reader-paths-db.R: values equal on the players both keep
  # (one player in the view only is on live too, D19), minutes to 0.1,
  # percentiles to 0.03, no player only in the reader.
  gate(!any(exact > 1e-9) && g$gap[["minutes"]] <= 0.1 && max(g$gap[grepl("^pr_", names(g$gap))]) <= 0.03 &&
       !length(g$only_b), "On/Off Summary = reader (D19 tolerances)")
  both <- !is.na(onoff[["On Net RTG"]]) & !is.na(onoff[["Off Net RTG"]])
  gate(identical(!is.na(onoff$pr_on_net), both) && identical(!is.na(onoff$pr_off_net), both),
       "Net RTG percentiles present exactly where both ratings are")
  gate(!length(cmp(onoff, reader, c("team_id", "player_id"), "On/Off Summary (all rows)", show = TRUE)$only_b),
       "no On/Off player only in the reader")

  for (pair in list(c("new_ppp", "get_team_ratings_dynamic", "Team Ratings"), c("new_ff", "get_team_four_factors_dynamic", "Team Four Factors"))) {
    view <- q("SELECT * FROM %s WHERE game_year::int = %d", pair[1], season)
    rd <- q("SELECT * FROM %s.%s(%d, p_start_date := '%s'::date, p_end_date := '%s'::date)", S, pair[2], season, win_start, win_end)
    view <- view[, setdiff(names(view), "team_name"), drop = FALSE]
    g <- cmp(view, rd, "team_id", pair[3], skip = "team_name")
    gate(!length(g$bad) && !length(g$only_a) && !length(g$only_b), paste(pair[3], "season view = reader"))
  }
  preset <- q("SELECT preset_variant, count(*) n FROM %s.team_ratings_preset_cache WHERE game_year = %d GROUP BY 1 ORDER BY 1", S, season)
  cat("       preset cache rows:", paste(sprintf("%s %d", preset$preset_variant, preset$n), collapse = ", "), "\n")

  cat("-- what moves for users (live rows before -> new rows)\n")
  cmp(q("SELECT * FROM old_trad"), trad, c("team_id", "player_id"), "Player Stats")
  cmp(q("SELECT * FROM old_onoff"), onoff, c("team_id", "player_id"), "On/Off Summary")
  cmp(q("SELECT * FROM old_ppp"), q("SELECT * FROM new_ppp WHERE game_year = %d", season), "team_id", "Team Ratings")
  run("ROLLBACK")
}, error = function(e) { try(run("ROLLBACK"), silent = TRUE); cat("FAILED A:", conditionMessage(e), "\n"); failed <<- failed + 1L })

Sys.sleep(15)

# ---- B. Lineups --------------------------------------------------------------
tryCatch({
  begin()
  st <- q("SELECT %s.season_start_date(%d)::text AS d", S, season)$d
  g_ids <- q("SELECT array_agg(game_id ORDER BY game_id)::text AS g FROM %s.schedule WHERE game_year = %d", S, season)$g
  run(read_sql("sql/functions/refresh_sub_lineups_incremental.sql"))
  run(temp_copy("sql/functions/fetch_lineups_all.sql", "fetch_lineups_all"))
  run(temp_copy("sql/functions/fetch_lineups_four_factors.sql", "fetch_lineups_four_factors"))
  before <- q("SELECT count(*) n FROM %s.sub_lineups_stats WHERE game_year = %d", S, season)$n
  zero0 <- q("SELECT count(*) FILTER (WHERE off_poss + def_poss = 0 AND minutes = 0) n FROM %s.sub_lineups_stats WHERE game_year = %d", S, season)$n
  cat(sprintf("       lineup groups with no possessions and no time before: %d\n", zero0))
  timed("refresh_sub_lineups_stats_for_games", sprintf("SELECT %s.refresh_sub_lineups_stats_for_games('%s'::int4[])", S, g_ids))
  # Groups that played only before the season start are rewritten with no
  # possessions and no time (the refresh upserts them); count them.
  zero <- q("SELECT count(*) FILTER (WHERE off_poss + def_poss = 0 AND minutes = 0) n FROM %s.sub_lineups_stats WHERE game_year = %d", S, season)$n
  cat(sprintf("       lineup groups %d; %d with no possessions and no time after the refresh\n", before, zero))
  cat("-- lineup reader: season shortcut (start .. 1 July) vs filtered path (start .. 30 June)\n")
  for (fn in c("fetch_lineups_all", "fetch_lineups_four_factors")) for (n in 2:5) {
    call <- function(end) q("SELECT * FROM pg_temp.%s(p_num_lineup := %d::int2, p_start_date := '%s'::date, p_end_date := '%s'::date, p_min_poss := 0, p_game_year := %d)",
                            fn, n, st, end, season)
    fast <- call(sprintf("%d-07-01", season)); slow <- call(sprintf("%d-06-30", season))
    key <- intersect(c("team_id", "sub_lineup_hash", "lineup_hash"), names(fast))
    # net_rtg: the shortcut differs by 0.1 on live today too (rounding).
    g <- cmp(fast, slow, key, sprintf("%s, %d players", fn, n), skip = c("net_rtg", grep("^pr_|rank", names(fast), value = TRUE)))
    gate(!length(g$bad) && !length(g$only_a) && !length(g$only_b), sprintf("%s %d: shortcut = filtered path", fn, n))
  }
  run("ROLLBACK")
}, error = function(e) { try(run("ROLLBACK"), silent = TRUE); cat("FAILED B:", conditionMessage(e), "\n"); failed <<- failed + 1L })

if (failed) { cat(sprintf("\n%d gate(s) FAILED - nothing applied\n", failed)); dbDisconnect(con); quit(status = 1L) }
cat("\nall gates passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_SEASON_START"), "1")) { dbDisconnect(con); quit(status = 0L) }

# ---- Apply -------------------------------------------------------------------
busy <- tryCatch(system2("gh", c("run", "list", "--status", "in_progress", "--json", "name", "-q", ".[].name"), stdout = TRUE),
                 error = function(e) "gh unavailable")
if (length(busy)) { dbDisconnect(con); stop("not applied: GitHub workflow(s) running or gh unavailable: ", paste(busy, collapse = ", ")) }

VIEWS <- c("team_ppp_ratings_mv", "team_four_factors_mv")
FUNCTIONS <- c("refresh_onoff_default_for_games", "refresh_player_advanced_stats_for_games",
  "compute_player_traditional_stats", "refresh_player_traditional_stats_for_games",
  "refresh_team_ratings_preset_cache_for_games", "refresh_sub_lineups_stats_for_games",
  "refresh_sub_lineups_stats", "fetch_lineups_all", "fetch_lineups_four_factors", "fetch_lineups_four_factors_csv")
fn_acl <- function() q("SELECT n.nspname || '.' || p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')' f, coalesce(p.proacl::text, '') a, coalesce(p.proconfig::text, '') c
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE n.nspname = '%s' AND p.proname IN (%s) ORDER BY 1", S, paste(sprintf("'%s'", FUNCTIONS), collapse = ", "))
view_acl <- function() q("SELECT c.relname v, coalesce(c.relacl::text, '') a FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = '%s' AND c.relname IN ('%s') ORDER BY 1", S, paste(VIEWS, collapse = "','"))
acl_set <- function(a) sort(strsplit(gsub("^\\{|\\}$", "", a), ",", fixed = TRUE)[[1]])
# The same CREATE OR REPLACE body, under its own name (no DROP).
body_of <- function(file, fn) sub(sprintf("CREATE FUNCTION pg_temp.%s(", fn), sprintf("CREATE OR REPLACE FUNCTION %s.%s(", S, fn),
                                  temp_copy(file, fn), fixed = TRUE)

deps <- q("SELECT DISTINCT d.refobjid::regclass::text AS view, c.oid::regclass::text AS dependent
  FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid JOIN pg_class c ON c.oid = r.ev_class
  WHERE d.refobjid IN (%s) AND c.oid <> d.refobjid",
  paste(sprintf("'%s.%s'::regclass", S, VIEWS), collapse = ", "))
if (nrow(deps)) { print(deps); dbDisconnect(con); stop("not applied: objects depend on the team views") }
fn0 <- fn_acl(); v0 <- view_acl()

# 1. Owner, refresh functions, team views.
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'"); run("SET LOCAL statement_timeout = '120s'")
run(sprintf("SET LOCAL search_path = %s, public", S))
run(OWNER)
run(sprintf("GRANT SELECT ON %s.season_starts TO app_readonly", S))
run(sprintf("GRANT EXECUTE ON FUNCTION %s.season_start_date(integer) TO app_readonly", S))
for (f in c(FUNCTION_FILES, "sql/functions/refresh_sub_lineups.sql")) run(read_sql(f))
for (v in VIEWS) {
  run(sprintf("DROP MATERIALIZED VIEW %s.%s", S, v))
  timed(paste("rebuild", v), read_sql(sprintf("sql/materialized_views/%s.sql", v)))
  old <- acl_set(v0$a[v0$v == v])
  for (item in old) {
    grantee <- sub("=.*$", "", item); privs <- sub("/.*$", "", sub("^[^=]*=", "", item))
    owner <- q("SELECT pg_get_userbyid(relowner) o FROM pg_class WHERE oid = '%s.%s'::regclass", S, v)$o
    if (grantee == owner || !grepl("r", privs, fixed = TRUE)) next
    run(sprintf("GRANT SELECT ON %s.%s TO %s", S, v, if (nzchar(grantee)) DBI::dbQuoteIdentifier(con, grantee) else "PUBLIC"))
  }
}
v1 <- view_acl(); f1 <- fn_acl()
same_views <- all(vapply(VIEWS, function(v) identical(acl_set(v0$a[v0$v == v]), acl_set(v1$a[v1$v == v])), logical(1)))
same_fns <- identical(fn0, f1)
if (!same_views || !same_fns) {
  run("ROLLBACK"); print(list(views_before = v0, views_after = v1)); dbDisconnect(con)
  stop("not applied: grants or function settings changed - rolled back")
}
run("COMMIT")
cat("APPLIED 1: owner, refresh functions, team views (grants unchanged)\n")

# 2. Season tables, newest season first.
run("SET statement_timeout = '300s'")
seasons <- q("SELECT DISTINCT game_year FROM %s.schedule WHERE game_year IS NOT NULL ORDER BY 1 DESC", S)$game_year
for (gy in seasons) {
  ids <- sprintf("'%s'::int4[]", q("SELECT array_agg(game_id ORDER BY game_id)::text g FROM %s.schedule WHERE game_year = %d", S, gy)$g)
  cat(sprintf("       season %d:\n", gy))
  for (fn in c("refresh_onoff_default_for_games", "refresh_player_advanced_stats_for_games",
               "refresh_player_traditional_stats_for_games", "refresh_sub_lineups_stats_for_games",
               "refresh_team_ratings_preset_cache_for_games"))
    timed(fn, sprintf("SELECT %s.%s(%s)", S, fn, ids))
  Sys.sleep(15)
}
cat("APPLIED 2: season tables refreshed, season by season\n")

# 3. Lineup readers.
run("BEGIN"); run("SET LOCAL lock_timeout = '5s'")
run(body_of("sql/functions/fetch_lineups_all.sql", "fetch_lineups_all"))
run(body_of("sql/functions/fetch_lineups_four_factors.sql", "fetch_lineups_four_factors"))
if (!identical(fn0, fn_acl())) { run("ROLLBACK"); dbDisconnect(con); stop("readers not installed: grants or settings changed - rolled back") }
run("COMMIT")
cat("APPLIED 3: lineup readers\n")

# 4. Data version: cached pages and Shiny's season caches rebuild.
run(sprintf("INSERT INTO %s.app_meta(key, value, updated_at) VALUES ('etl_full_last_success', '%s', now())
  ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()", S, format(Sys.time(), "%Y-%m-%d %H:%M:%S", tz = "UTC")))
cat("APPLIED 4: data version advanced\n")

# 5. Checks.
run("SET default_transaction_read_only = on")
gate(isTRUE(q("SELECT has_function_privilege('app_readonly', '%s.season_start_date(integer)', 'EXECUTE') ok", S)$ok) &&
     isTRUE(q("SELECT has_table_privilege('app_readonly', '%s.season_starts', 'SELECT') ok", S)$ok) &&
     all(vapply(VIEWS, function(v) isTRUE(q("SELECT has_table_privilege('app_readonly', '%s.%s', 'SELECT') ok", S, v)$ok), logical(1))),
     "app_readonly reads the owner and the team views")
pre <- q("SELECT count(*) n FROM %1$s.player_traditional_by_game f JOIN %1$s.schedule s ON s.game_id = f.game_id
  JOIN %1$s.season_starts ss ON ss.game_year = s.game_year WHERE s.game_date < ss.start_date", S)$n
cat(sprintf("       %s player-game rows before a season start (per-game table, kept: dated pages read them)\n", format(pre)))
for (gy in seasons) {
  r <- q("SELECT (SELECT count(*) FROM %1$s.team_ppp_ratings_mv WHERE game_year = %2$d) ppp,
                 (SELECT count(*) FROM %1$s.team_four_factors_mv WHERE game_year = %2$d) ff,
                 (SELECT count(*) FROM %1$s.player_traditional_stats_mv WHERE game_year = %2$d) trad,
                 (SELECT count(*) FROM %1$s.onoff_default_mv WHERE \"Year\" = %2$d) onoff,
                 (SELECT count(*) FROM %1$s.sub_lineups_stats WHERE game_year = %2$d) groups", S, gy)
  cat(sprintf("       %d: team views %s/%s, Player Stats %s, On/Off %s, lineup groups %s\n", gy, r$ppp, r$ff, r$trad, r$onoff, r$groups))
}
dbDisconnect(con)
cat(if (failed) sprintf("\n%d check(s) FAILED after apply\n", failed) else "\nAPPLIED and checked\n")
