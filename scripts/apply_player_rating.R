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
  "sql/functions/player_rating_plays.sql"
)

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

if (length(failed)) { x("ROLLBACK"); stop("FAILED: ", paste(failed, collapse = ", ")) }
if (apply_mode) { x("COMMIT"); cat("COMMITTED\n") } else { x("ROLLBACK"); cat("rolled back\n") }
