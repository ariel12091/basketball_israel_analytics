# Apply the player rating (docs/superpowers/specs/2026-12-25-player-rating-design.md,
# plan docs/superpowers/plans/2026-12-25-player-rating.md).
#
# Dry run by default: one transaction, the SQL files below, every gate, then
# ROLLBACK. --apply with CONFIRM_PLAYER_RATING=1 commits (only on the user's
# word "apply").
#
# RATING_SCOPE: light (default; the latest 3 games of each league plus the
# fixed games the gates name) or season (every game of the current season:
# heavy, ask first). RATING_LEAGUES: il,euro (default).

args <- commandArgs(TRUE)
apply_mode <- "--apply" %in% args
confirm <- identical(Sys.getenv("CONFIRM_PLAYER_RATING", "0"), "1")
if (apply_mode && !confirm) stop("--apply needs CONFIRM_PLAYER_RATING=1")
scope <- Sys.getenv("RATING_SCOPE", "light")
leagues <- strsplit(Sys.getenv("RATING_LEAGUES", "il,euro"), ",")[[1]]

readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L,
  dbname = Sys.getenv("PG_DB"), user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
etl_mark <- function() q("SELECT count(*) || '/' || coalesce(max(processed_at)::text, '') || '/' ||
                                 coalesce((SELECT value FROM basketball_test.app_meta WHERE key = 'etl_full_last_success'), '') AS m
                          FROM basketball_test.etl_processed_games")$m
secs <- function(t0) as.numeric(difftime(Sys.time(), t0, units = "secs"))
failed <- character()
gate <- function(name, ok, detail = "") {
  cat(sprintf("%-4s %-24s %s\n", if (isTRUE(ok)) "ok" else "FAIL", name, detail))
  if (!isTRUE(ok)) failed <<- c(failed, name)
}
int_array <- function(v) paste0("{", paste(v, collapse = ","), "}")

# The SQL this applies, in order.
SQL_FILES <- c(
  "sql/functions/player_rating_plays.sql",
  "sql/functions/player_rating_credits.sql",
  "sql/functions/compute_player_stats_actions_by_game.sql",
  "sql/functions/compute_player_traditional_by_game.sql"
)
# Stage B reads the per-game tables. A dry run cannot add columns to the live
# tables without locking them for the whole run, so it builds temporary copies
# for the games in scope and points stage B at them (TABLES -> pg_temp).
SQL_FILES_B <- c(
  "sql/functions/player_rating_finish.sql",
  "sql/functions/player_rating_constants.sql",
  "sql/functions/get_player_traditional_from_games.sql",
  "sql/functions/get_player_traditional_custom_clutch.sql",
  "sql/functions/compute_player_traditional_stats.sql"
)
RATING_COLS <- c("pf", "fd", "blka", "used_poss", "val_raw", "lev_raw", "lev_abs_w", "val_abs")

season_games <- function(lg) {
  sch <- if (lg == "il") "basketball_test.final_schedule_mv" else "euroleague.final_schedule"
  g <- q(sprintf("SELECT f.game_id FROM %s f WHERE f.is_home AND f.has_won IS NOT NULL
                   AND f.game_year = (SELECT max(game_year) FROM %s) ORDER BY f.game_id", sch, sch))$game_id
  if (scope == "season") g else tail(g, 3)
}
FIXED <- list(il = list(study = c(24L, 200L, 466L), ot = 64942L), euro = list(study = integer(), ot = 1681L))

TABLES <- c(player_traditional_by_game = "compute_player_traditional_by_game(%s, FALSE)",
            default_clutch_player_totals_by_game = "compute_player_traditional_by_game(%s, TRUE)",
            player_stats_actions_by_game = "compute_player_stats_actions_by_game(%s)")
SEASON_TABLE <- "player_traditional_stats_mv"

# ---- Task 4: build, check and swap the Israeli tables ----------------------
# --rehearse builds <table>__new for every table and season, runs row_counts,
# then drops them: it writes new tables only and changes nothing live.
# --apply does the same, then swaps in one short transaction that also deploys
# every function and replays their grants, keeping <table>__old as the
# rollback copy. --cleanup drops the __old tables.
# The __new tables are filled by pg_temp copies of the new functions, so no
# live function changes before the swap: the nightly ETL never meets new
# functions on old tables.
# A nightly ETL that loads games between the build and the swap writes them to
# the live tables only, so the swap would lose them (review minor M12): the
# swap locks etl_processed_games and refuses if it, or the ETL's last-success
# stamp (a game_ids re-run moves only that), changed since the build.
rehearse <- "--rehearse" %in% args
cleanup <- "--cleanup" %in% args
FN_A <- c("player_rating_plays", "player_rating_credits",
          "compute_player_stats_actions_by_game", "compute_player_traditional_by_game")
FN_B <- c("player_rating_finish", "player_rating_constants", "get_player_traditional_from_games",
          "get_player_traditional_custom_clutch", "compute_player_traditional_stats")
# New functions get what their callers need: the readers run as app_readonly.
NEW_GRANTS <- list(player_rating_plays = "service_role", player_rating_credits = "service_role",
                   player_rating_finish = c("app_readonly", "service_role"),
                   player_rating_constants = c("app_readonly", "service_role"))
read_sql <- function(f) paste(readLines(f, warn = FALSE), collapse = "\n")
to_temp <- function(sql, fns, tables = character()) {
  for (fn in fns) sql <- gsub(paste0("basketball_test.", fn, "("), paste0("pg_temp.", fn, "("), sql, fixed = TRUE)
  for (tb in tables) sql <- gsub(paste0("basketball_test\\.", tb, "(?![A-Za-z0-9_])"),
                                 paste0("basketball_test.", tb, "__new"), sql, perl = TRUE)
  left <- fns[vapply(fns, function(fn) grepl(paste0("basketball_test.", fn), sql, fixed = TRUE), logical(1))]
  if (length(left)) stop("to_temp left live references to: ", paste(left, collapse = ", "))
  sql
}
cols_of <- function(tb) q("SELECT attname FROM pg_attribute WHERE attrelid = $1::regclass AND attnum > 0
                           AND NOT attisdropped ORDER BY attnum", list(paste0("basketball_test.", tb)))$attname
seasons_of <- function(tb) q(sprintf("SELECT DISTINCT game_year FROM basketball_test.%s ORDER BY 1", tb))$game_year
qi <- function(v) as.character(dbQuoteIdentifier(con, v))
idx_of <- function(tb) q("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'basketball_test' AND tablename = $1", list(tb))

# Indexes (under a temporary name), row security, policies and grants of the
# live table, on its __new copy.
dress <- function(tb) {
  new <- paste0("basketball_test.", tb, "__new")
  ix <- idx_of(tb)
  for (i in seq_len(nrow(ix))) {
    from <- sprintf(" INDEX %s ON basketball_test.%s ", ix$indexname[i], tb)
    def <- sub(from, sprintf(" INDEX %s__n ON %s ", ix$indexname[i], new), ix$indexdef[i], fixed = TRUE)
    if (identical(def, ix$indexdef[i])) stop("cannot rename index ", ix$indexname[i])
    x(def)
  }
  if (isTRUE(q("SELECT relrowsecurity FROM pg_class WHERE oid = $1::regclass", list(paste0("basketball_test.", tb)))$relrowsecurity))
    x(sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY", new))
  pol <- q("SELECT policyname, permissive, cmd, array_to_string(roles, ',') AS roles, qual, with_check
            FROM pg_policies WHERE schemaname = 'basketball_test' AND tablename = $1", list(tb))
  for (i in seq_len(nrow(pol)))
    x(sprintf("CREATE POLICY %s ON %s AS %s FOR %s TO %s%s%s", qi(pol$policyname[i]), new, pol$permissive[i], pol$cmd[i],
              paste(qi(strsplit(pol$roles[i], ",")[[1]]), collapse = ", "),
              if (is.na(pol$qual[i])) "" else sprintf(" USING (%s)", pol$qual[i]),
              if (is.na(pol$with_check[i])) "" else sprintf(" WITH CHECK (%s)", pol$with_check[i])))
  gr <- q("SELECT grantee, string_agg(privilege_type, ', ') AS p FROM information_schema.role_table_grants
           WHERE table_schema = 'basketball_test' AND table_name = $1 AND grantee <> current_user GROUP BY grantee", list(tb))
  for (i in seq_len(nrow(gr))) x(sprintf("GRANT %s ON %s TO %s", gr$p[i], new, qi(gr$grantee[i])))
  x(sprintf("ANALYZE %s", new))
}

# row_counts: per season, the __new table holds exactly the live table's rows
# on every column the live table has (EXCEPT ALL both ways).
row_counts <- function(tb) {
  cl <- paste(qi(cols_of(tb)), collapse = ", ")
  for (y in seasons_of(tb)) {
    r <- q(sprintf("SELECT (SELECT count(*) FROM (SELECT %1$s FROM basketball_test.%2$s WHERE game_year = $1
                              EXCEPT ALL SELECT %1$s FROM basketball_test.%2$s__new WHERE game_year = $1) a) AS only_old,
                           (SELECT count(*) FROM (SELECT %1$s FROM basketball_test.%2$s__new WHERE game_year = $1
                              EXCEPT ALL SELECT %1$s FROM basketball_test.%2$s WHERE game_year = $1) b) AS only_new,
                           (SELECT count(*) FROM basketball_test.%2$s WHERE game_year = $1) AS n", cl, tb), list(y))
    gate(sprintf("row_counts %s %s", y, tb), r$only_old == 0 && r$only_new == 0,
         sprintf("%d rows; %d only in the live table, %d only in __new", r$n, r$only_old, r$only_new))
  }
}

build_new <- function() {
  x("SET work_mem = '256MB'"); x("SET statement_timeout = '30min'")
  for (f in SQL_FILES) x(to_temp(read_sql(f), FN_A))
  for (tb in names(TABLES)) {
    new <- paste0("basketball_test.", tb, "__new")
    x(sprintf("DROP TABLE IF EXISTS %s", new))
    x(sprintf("CREATE TABLE %s AS SELECT * FROM pg_temp.%s WITH NO DATA", new, sprintf(TABLES[[tb]], "'{}'::int4[]")))
    oc <- cols_of(tb); nc <- cols_of(paste0(tb, "__new"))
    if (!identical(nc[seq_along(oc)], oc) || !identical(nc[-seq_along(oc)], RATING_COLS))
      stop(tb, ": __new columns are not the live columns followed by the rating's")
    for (y in seasons_of(tb)) {
      g <- q(sprintf("SELECT DISTINCT game_id FROM basketball_test.%s WHERE game_year = $1 ORDER BY 1", tb), list(y))$game_id
      t0 <- Sys.time()
      # one committed transaction per 60 games: no transaction holds a season
      for (ch in split(g, ceiling(seq_along(g) / 60))) {
        x("BEGIN")
        x(sprintf("INSERT INTO %s SELECT * FROM pg_temp.%s", new, sprintf(TABLES[[tb]], sprintf("'%s'::int4[]", int_array(ch)))))
        x("COMMIT")
      }
      cat(sprintf("%s__new %s: %d games (%.0fs)\n", tb, y, length(g), secs(t0)))
    }
    dress(tb)
    row_counts(tb)
  }
  # The season table, summed from the __new per-game tables.
  for (f in SQL_FILES_B[basename(SQL_FILES_B) %in% c("player_rating_finish.sql", "player_rating_constants.sql",
                                                     "compute_player_traditional_stats.sql")])
    x(to_temp(read_sql(f), FN_B, names(TABLES)))
  new <- paste0("basketball_test.", SEASON_TABLE, "__new")
  x(sprintf("DROP TABLE IF EXISTS %s", new))
  x(sprintf("CREATE TABLE %s AS SELECT * FROM pg_temp.compute_player_traditional_stats('%s'::int4[])",
            new, int_array(seasons_of(SEASON_TABLE))))
  dress(SEASON_TABLE)
  row_counts(SEASON_TABLE)
}

fn_grantees <- function(fns) {
  a <- q("SELECT p.proname, p.proacl::text AS acl FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
          WHERE n.nspname = 'basketball_test' AND p.proname = ANY($1::text[])", list(int_array(fns)))
  out <- lapply(split(a$acl, a$proname), function(acls) {
    e <- unlist(strsplit(gsub("[{}]", "", acls), ","))
    e <- e[grepl("=X", e, fixed = TRUE)]
    setdiff(unique(sub("=.*", "", e)), c("", "postgres"))
  })
  out
}

swap <- function() {
  before <- fn_grantees(c(FN_A, FN_B))
  all_tables <- c(names(TABLES), SEASON_TABLE)
  ix <- lapply(stats::setNames(all_tables, all_tables), function(tb) idx_of(tb)$indexname)
  x("BEGIN")
  x("SET LOCAL lock_timeout = '5s'")
  x("LOCK TABLE basketball_test.etl_processed_games IN SHARE MODE")
  now_mark <- etl_mark()
  if (!identical(now_mark, ETL_MARK)) {
    x("ROLLBACK")
    stop("an ETL run loaded games after the build began (", ETL_MARK, " -> ", now_mark,
         "): the __new tables lack them; re-run --apply")
  }
  for (tb in all_tables) {
    x(sprintf("ALTER TABLE basketball_test.%s RENAME TO %s__old", tb, tb))
    for (i in ix[[tb]]) x(sprintf("ALTER INDEX basketball_test.%s RENAME TO %s__old", i, i))
    x(sprintf("ALTER TABLE basketball_test.%s__new RENAME TO %s", tb, tb))
    for (i in ix[[tb]]) x(sprintf("ALTER INDEX basketball_test.%s__n RENAME TO %s", i, i))
  }
  for (f in c(SQL_FILES, SQL_FILES_B)) { x(read_sql(f)); cat("deployed", f, "\n") }
  grantees <- before
  for (fn in names(NEW_GRANTS)) grantees[[fn]] <- union(grantees[[fn]], NEW_GRANTS[[fn]])
  sig <- q("SELECT p.proname, pg_get_function_identity_arguments(p.oid) AS a FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = 'basketball_test' AND p.proname = ANY($1::text[])", list(int_array(c(FN_A, FN_B))))
  for (i in seq_len(nrow(sig))) for (r in grantees[[sig$proname[i]]])
    x(sprintf("GRANT EXECUTE ON FUNCTION basketball_test.%s(%s) TO %s", sig$proname[i], sig$a[i], qi(r)))
  x("UPDATE basketball_test.app_meta SET value = to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
     updated_at = now() WHERE key = 'etl_full_last_success'")
  x("COMMIT")
  cat("SWAPPED; rollback copies kept as <table>__old\n")
}

if (cleanup) {
  for (tb in c(names(TABLES), SEASON_TABLE)) {
    if (!all(c("pir", RATING_COLS)[if (tb == SEASON_TABLE) 1 else -1] %in% cols_of(tb))) stop(tb, " is not the swapped table")
    x(sprintf("DROP TABLE IF EXISTS basketball_test.%s__old", tb)); cat("dropped", tb, "__old\n")
  }
  quit(save = "no")
}
if (rehearse || apply_mode) {
  if (!identical(leagues, "il")) stop("--rehearse and --apply swap the Israeli tables: set RATING_LEAGUES=il")
  ETL_MARK <- etl_mark()
  t0 <- Sys.time()
  build_new()
  cat(sprintf("built in %.0fs\n", secs(t0)))
  if (length(failed) || !apply_mode) {
    for (tb in c(names(TABLES), SEASON_TABLE)) x(sprintf("DROP TABLE IF EXISTS basketball_test.%s__new", tb))
    if (length(failed)) stop("FAILED: ", paste(failed, collapse = ", "), " (dropped the __new tables)")
    cat("rehearsal ok; dropped the __new tables\n")
    quit(save = "no")
  }
  swap()
  x("RESET work_mem")
}

cat("mode:", if (apply_mode) "APPLIED: gates on the live tables" else "DRY RUN (rolls back)", "| scope:", scope, "\n")
x("BEGIN")
x("SET LOCAL statement_timeout = '30min'")
if (!apply_mode) for (f in SQL_FILES) { x(read_sql(f)); cat("applied", f, "\n") }
apply_stage_b <- function(games) {
  if (apply_mode) return(invisible())
  ga <- sprintf("'%s'::int4[]", int_array(games))
  if (!apply_mode) {
    t0 <- Sys.time()
    for (tb in names(TABLES))
      x(sprintf("CREATE TEMP TABLE %s ON COMMIT DROP AS SELECT * FROM basketball_test.%s", tb, sprintf(TABLES[[tb]], ga)))
    cat(sprintf("temporary per-game tables for %d games (%.0fs)\n", length(games), secs(t0)))
  }
  for (f in SQL_FILES_B) {
    sql <- paste(readLines(f, warn = FALSE), collapse = "\n")
    if (!apply_mode) for (tb in names(TABLES)) sql <- gsub(paste0("basketball_test.", tb), paste0("pg_temp.", tb), sql, fixed = TRUE)
    x(sql); cat("applied", f, if (!apply_mode) "(on the temporary tables)" else "", "\n")
  }
}

# ---- Task 1: the rating walk ----------------------------------------------
rating_plays <- function(lg, g) q("SELECT * FROM basketball_test.player_rating_plays($1::text, $2::int4)", list(lg, g))
wpa_plays <- function(lg, g) q("SELECT action_id, player_id, kind, wpa FROM basketball_test.player_wpa_plays($1::text, $2::int4)
                                 WHERE line = 'player' AND kind NOT LIKE 'opponent %'", list(lg, g))
key <- function(d) paste(d$action_id, d$player_id, d$kind)

for (lg in leagues) {
  gs <- unique(c(season_games(lg), FIXED[[lg]]$study, FIXED[[lg]]$ot))
  # same_walk: every WPA credit row (no defensive share) is a rating row with the
  # same wpa; the rating's extra rows are plays whose win chance did not move.
  miss <- 0; extra_moved <- 0; wdiff <- 0
  for (g in gs) {
    r <- rating_plays(lg, g); w <- wpa_plays(lg, g)
    m <- match(key(w), key(r))
    miss <- miss + sum(is.na(m))
    wdiff <- max(wdiff, abs(r$wpa[m[!is.na(m)]] - w$wpa[!is.na(m)]), 0)
    extra <- setdiff(seq_len(nrow(r)), m)
    extra_moved <- extra_moved + sum(abs(r$wpa[extra]) >= 1e-12)
  }
  gate(paste("same_walk", lg), miss == 0 && extra_moved == 0 && wdiff < 1e-12,
       sprintf("%d games: %d WPA rows missing, %d extra rows that move win chance, largest wpa diff %.1e",
               length(gs), miss, extra_moved, wdiff))

  # ot_finite: every credit row of an overtime game has a finite, positive leverage.
  r <- rating_plays(lg, FIXED[[lg]]$ot)
  gate(paste("ot_finite", lg), nrow(r) > 0 && all(is.finite(r$lev) & r$lev > 0 & is.finite(r$val)),
       sprintf("game %d: %d rows, %d bad leverage", FIXED[[lg]]$ot, nrow(r), sum(!(is.finite(r$lev) & r$lev > 0))))
}

# matches_study: per player, the study's A (reference/plays_steal.sql, its fixed
# 0.21 steal bonus replaced by the active fit's steal value) equals sum(val).
if ("il" %in% leagues) {
  ref <- paste(readLines("docs/superpowers/specs/2026-12-25-player-rating-reference/plays_steal.sql", warn = FALSE), collapse = "\n")
  ref <- gsub("0.21::double precision", "(SELECT m.steal_value FROM basketball_test.win_prob_model m WHERE m.active)", ref, fixed = TRUE)
  # the study called the 6-argument wpa_state_value (before the steal input); its
  # wpa column is not compared, so a temporary 6-argument wrapper serves it.
  x("CREATE FUNCTION pg_temp.wpa_state_value(m basketball_test.win_prob_model, margin double precision, ball integer,
       loose double precision, t double precision, mu double precision) RETURNS double precision LANGUAGE sql STABLE
     AS $$ SELECT basketball_test.wpa_state_value(m, margin, ball, loose, FALSE, t, mu) $$")
  ref <- gsub("basketball_test.wpa_state_value(", "pg_temp.wpa_state_value(", ref, fixed = TRUE)
  worst <- 0
  for (g in FIXED$il$study) {
    s <- dbGetQuery(con, ref, params = list(g))
    s <- s[s$line == "player" & !is.na(s$player) & !grepl("^opponent ", s$kind) & !is.na(s$pts), ]
    a <- tapply(s$pts, s$player, sum)
    r <- rating_plays("il", g); b <- tapply(r$val, r$player_id, sum)
    ids <- union(names(a), names(b)); a <- a[ids]; b <- b[ids]; a[is.na(a)] <- 0; b[is.na(b)] <- 0
    worst <- max(worst, abs(a - b))
  }
  gate("matches_study il", worst < 1e-9, sprintf("games %s: largest per-player difference %.1e",
                                                 paste(FIXED$il$study, collapse = ","), worst))
}

# ---- Task 2: Israeli per-game counts --------------------------------------
if ("il" %in% leagues) {
  sums <- function(d, by) {
    if (!nrow(d)) return(setNames(data.frame(integer(), integer(), matrix(numeric(), 0, length(RATING_COLS))),
                                  c("team_id", "player_id", RATING_COLS)))
    a <- aggregate(d[RATING_COLS], d[by], function(v) sum(as.numeric(v)))
    names(a)[seq_along(by)] <- c("team_id", "player_id"); a
  }
  cmp <- function(a, b) {   # largest difference per column between two keyed tables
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
  window <- function(d) (d$pre_abs_margin <= 5 | d$is_overtime) & (d$regulation_seconds_remaining <= 300 | d$is_overtime)
  tg <- 0; tc <- 0; lost <- 0; parts_off <- 0
  gs <- unique(c(season_games("il"), FIXED$il$study, FIXED$il$ot))
  for (g in gs) {
    ga <- int_array(g)
    full <- q("SELECT * FROM basketball_test.compute_player_traditional_by_game($1::int4[], FALSE)", list(ga))
    clu <- q("SELECT * FROM basketball_test.compute_player_traditional_by_game($1::int4[], TRUE)", list(ga))
    act <- q("SELECT * FROM basketball_test.compute_player_stats_actions_by_game($1::int4[])", list(ga))
    act <- act[!is.na(act$action_player_id) & act$action_player_id > 0, ]   # 0 = team actions, not in the per-game table
    tg <- max(tg, cmp(sums(full, c("team_id", "player_id")), sums(act, c("team_id", "action_player_id"))))
    tc <- max(tc, cmp(sums(clu, c("team_id", "player_id")), sums(act[window(act), ], c("team_id", "action_player_id"))))
    walk <- q("SELECT coalesce(sum(val), 0) AS v FROM basketball_test.player_rating_plays('il', $1::int4)", list(g))$v
    lost <- max(lost, abs(sum(full$val_raw) - walk), abs(sum(act$val_raw) - walk))
    n <- q("SELECT count(DISTINCT id) FILTER (WHERE type = 'foul') AS pf,
                   count(DISTINCT id) FILTER (WHERE type = 'foul-drawn') AS fd,
                   count(DISTINCT id) FILTER (WHERE type = 'shot' AND parameters_made = 'blocked') AS blka
              FROM basketball_test.df_pts_poss_lineups_longer_mv WHERE game_id = $1::int4 AND player_id > 0", list(g))
    parts_off <- parts_off + abs(sum(full$pf) - n$pf) + abs(sum(full$fd) - n$fd) + abs(sum(full$blka) - n$blka)
  }
  gate("twin_game il", tg < 1e-9, sprintf("%d games: largest per-player difference, per-game vs action rows %.1e", length(gs), tg))
  gate("twin_clutch il", tc < 1e-9, sprintf("%d games: largest difference inside the standard window %.1e", length(gs), tc))
  gate("credit_kept il", lost < 1e-9, sprintf("largest per-game difference from the walk's total %.1e", lost))
  gate("pir_parts_complete il", parts_off == 0, sprintf("%d fouls / fouls drawn / blocked shots not counted once", parts_off))
  # no_walk_game: a scheduled game with no play-by-play (2025 State Cup) computes without error.
  nw <- tryCatch(q("SELECT * FROM basketball_test.compute_player_traditional_by_game('{737922}'::int4[], FALSE)"), error = function(e) e)
  gate("no_walk_game il", !inherits(nw, "error") && all(c(0, nw$val_raw) == 0),
       if (inherits(nw, "error")) conditionMessage(nw) else sprintf("%d rows", nrow(nw)))
}

# ---- Task 3: Israeli readers and the season table -------------------------
if ("il" %in% leagues) {
  apply_stage_b(season_games("il"))
  min_players <- if (scope == "season") 100 else 20
  gy <- q("SELECT max(game_year) AS y FROM basketball_test.final_schedule_mv")$y
  win <- c(q("SELECT basketball_test.season_start_date($1::int4)::text AS d", list(gy))$d, sprintf("%d-07-01", gy))
  cst <- function(mm, ms, mt, force) q("SELECT * FROM basketball_test.player_rating_constants($1::int4, $2::int4, $3::text, $4::int4, FALSE, $5::bool)",
                                       list(gy, mm, ms, mt, force))
  rel <- function(a, b) max(abs(unlist(a) - unlist(b)) / pmax(abs(unlist(b)), 1e-12))
  c0 <- cst(NA, "all", NA, FALSE); c0f <- cst(NA, "all", NA, TRUE)
  c5 <- cst(5L, "all", 300L, FALSE); c5f <- cst(5L, "all", 300L, TRUE)
  gate("constants_branches il", all(is.finite(unlist(c(c0, c5)))) && rel(c0f, c0) < 1e-6 && rel(c5f, c5) < 1e-6,
       sprintf("no clutch k_val %.4f k_lev %.4f n %.4f u %.4f (action rows: largest relative gap %.1e); standard window gap %.1e",
               c0$k_val, c0$k_lev, c0$n, c0$u, rel(c0f, c0), rel(c5f, c5)))
  ctx <- function(team = NA, mm = NA, ms = "all", mt = NA)
    list(gy, win[1], win[2], team, NA, NA, "all", "all", "all", NA, "net", mm, ms, mt, FALSE, NA, NA, NA)
  types <- "$1::int4,$2::date,$3::date,$4::text,$5::text,$6::text,$7::text,$8::text,$9::text,$10::int4,$11::text,$12::int4,$13::text,$14::int4,$15::bool,$16::int4,$17::int4,$18::int4"
  fg <- function(...) q(sprintf("SELECT * FROM basketball_test.get_player_traditional_from_games(%s)", types), ctx(...))
  cc <- function(...) q(sprintf("SELECT * FROM basketball_test.get_player_traditional_custom_clutch(%s)", types), ctx(...))
  RC <- c("pir", "value", "lev_value")
  gap <- function(a, b) {
    m <- merge(a[c("team_id", "player_id", RC)], b[c("team_id", "player_id", RC)], by = c("team_id", "player_id"))
    list(n = nrow(m), only = nrow(a) + nrow(b) - 2 * nrow(m),
         gap = max(sapply(RC, function(k) max(abs(as.numeric(m[[paste0(k, ".x")]]) - as.numeric(m[[paste0(k, ".y")]])), 0))))
  }
  g <- gap(fg(mm = 5L, mt = 300L), cc(mm = 5L, mt = 300L))
  gate("paths_agree il", g$n > min_players / 4 && g$only == 0 && g$gap < 1e-9, sprintf("standard window: %d players, %d on one side, largest gap %.2g", g$n, g$only, g$gap))
  season <- q("SELECT * FROM basketball_test.compute_player_traditional_stats(ARRAY[$1::int4])", list(gy))
  full <- fg()
  g <- gap(season, full)
  gate("season_equals_filtered il", g$n > min_players && g$only == 0 && g$gap < 1e-9, sprintf("%d players, %d on one side, largest gap %.2g", g$n, g$only, g$gap))
  # Centring holds over the constants' population: every player on the floor
  # in the window. The displayed table leaves out players with no play in it
  # (has_actor_stats), whose rows carry only the negative centring, so its own
  # sum is not zero inside a clutch window.
  schema <- if (apply_mode) "basketball_test" else "pg_temp"
  cen <- function(tb, mm, mt) q(sprintf("
    SELECT abs(sum(rf.value)) / sum(abs(rf.value)) AS v, abs(sum(rf.lev_value)) / sum(abs(rf.lev_value)) AS l
    FROM (SELECT t.team_id, t.player_id, sum(t.val_raw) AS v, sum(t.lev_raw) AS l,
                 sum(t.used_poss)::int4 AS u, sum(t.poss_on_floor)::int4 AS p
            FROM %s.%s t
            JOIN basketball_test.schedule s ON s.game_id = t.game_id
            JOIN basketball_test.season_starts ss ON ss.game_year = s.game_year AND s.game_date >= ss.start_date
           WHERE s.game_year = $1 GROUP BY 1, 2) x
    CROSS JOIN basketball_test.player_rating_constants($1::int4, $2::int4, 'all', $3::int4) c
    CROSS JOIN LATERAL basketball_test.player_rating_finish(x.v, x.l, x.u, x.p, c.k_val, c.k_lev, c.n, c.u) rf",
    schema, tb), list(gy, mm, mt))
  c_all <- cen("player_traditional_by_game", NA, NA); c_std <- cen("default_clutch_player_totals_by_game", 5L, 300L)
  gate("centred il", max(unlist(c(c_all, c_std))) < 1e-9,
       sprintf("|sum| / sum|x| over every player on the floor: value %.1e lev %.1e; standard window value %.1e lev %.1e",
               c_all$v, c_all$l, c_std$v, c_std$l))
  team <- full$team_id[1]
  g <- gap(fg(team = as.character(team)), full[full$team_id == team, ])
  gate("filters_keep_constants il", g$n > 5 && g$gap < 1e-9, sprintf("team %s: %d players, largest gap %.2g", team, g$n, g$gap))
  z <- q("SELECT * FROM basketball_test.player_rating_finish(0, 0, 0, 0, 0.065, 0.065, 1.2, 0.23)")
  gate("zero_poss il", isTRUE(z$value == 0 && z$lev_value == 0), sprintf("value %s lev_value %s", z$value, z$lev_value))
  ew <- tryCatch(cc(mm = 0L, ms = "tied", mt = 0L), error = function(e) e)
  gate("empty_window il", !inherits(ew, "error"),
       if (inherits(ew, "error")) conditionMessage(ew) else sprintf("%d rows, %d with a value", nrow(ew), sum(!is.na(ew$value))))
}

# The gate transaction only reads (and makes pg_temp helpers): it always rolls back.
x("ROLLBACK")
if (length(failed)) stop("FAILED: ", paste(failed, collapse = ", "),
                         if (apply_mode) " -- AFTER the swap: the old tables are kept as <table>__old" else "")
cat(if (apply_mode) "all gates ok on the live tables\n" else "rolled back\n")
