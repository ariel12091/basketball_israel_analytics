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
RATING_COLS <- c("pf", "fd", "blka", "used_poss", "val_raw", "lev_raw", "lev_abs_w", "val_abs")

season_games <- function(lg) {
  sch <- if (lg == "il") "basketball_test.final_schedule_mv" else "euroleague.final_schedule"
  g <- q(sprintf("SELECT f.game_id FROM %s f WHERE f.is_home AND f.has_won IS NOT NULL
                   AND f.game_year = (SELECT max(game_year) FROM %s) ORDER BY f.game_id", sch, sch))$game_id
  if (scope == "season") g else tail(g, 3)
}
FIXED <- list(il = list(study = c(24L, 200L, 466L), ot = 64942L), euro = list(study = integer(), ot = 1681L))

cat("mode:", if (apply_mode) "APPLY (commits)" else "DRY RUN (rolls back)", "| scope:", scope, "\n")
x("BEGIN")
x("SET LOCAL statement_timeout = '30min'")
for (f in SQL_FILES) { x(paste(readLines(f, warn = FALSE), collapse = "\n")); cat("applied", f, "\n") }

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

if (length(failed)) { x("ROLLBACK"); stop("FAILED: ", paste(failed, collapse = ", ")) }
if (apply_mode) { x("COMMIT"); cat("COMMITTED\n") } else { x("ROLLBACK"); cat("rolled back\n") }
