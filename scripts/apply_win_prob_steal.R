# Win probability: the ball after a steal (sql/migrations/2026-12-24_win_prob_steal.sql,
# docs/superpowers/specs/2026-12-24-win-prob-steal-design.md).
#
# The migration adds a column to win_prob_model. Inside a long rolled-back
# transaction that would hold a lock every Gameflow read waits on, so the dry
# runs build the new functions in a throwaway schema, wp_dry, beside the live
# ones (a copy of win_prob_model with the new column; every function the
# migration touches, plus win_prob_mu() and player_wpa(), which take the model's
# row type). Nothing live is changed or locked; every step rolls back.
#
#   --sql FILE [--fit RDS]  write the wp_dry SQL, for scripts/apply_player_wpa.R:
#        WPA_SQL=FILE WPA_SCHEMA=wp_dry Rscript scripts/apply_player_wpa.R
#      (gate 1: game_win_probability() of every game identical to the live one;
#      gates 2-11 on the current season, 11: every game's credits identical).
#      With --fit, the fit FIT_OUT saved (scripts/fit_win_probability.R) is
#      added to the copy as the active row; run with WPA_EXPECT_CHANGE=1.
#   --dump FILE             every possession state of both leagues from the new
#      win_prob_states(), for WIN_PROB_STATES=FILE scripts/fit_win_probability.R.
#   --apply                 the real migration in one short transaction: a few
#      games of each league identical before and after, grants restored, then
#      ROLLBACK, or COMMIT with CONFIRM_WIN_PROB_STEAL=1. The active fit keeps
#      steal_value 0 until scripts/fit_win_probability.R --write stores a new one.
args <- commandArgs(trailingOnly = TRUE)
arg <- function(k) { i <- match(k, args); if (is.na(i)) NA_character_ else args[i + 1] }
MIGRATION <- "sql/migrations/2026-12-24_win_prob_steal.sql"
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
on.exit(dbDisconnect(con))
q <- function(sql, params = NULL) dbGetQuery(con, sql, params = params)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
fixed_sub <- function(s, old, new) gsub(old, new, s, fixed = TRUE)

# The migration, rewritten into wp_dry.
dry_sql <- function(fit = NULL) {
  m <- readLines(MIGRATION, encoding = "UTF-8", warn = FALSE)
  m <- m[!grepl("^(DROP FUNCTION|REVOKE |GRANT )", m)]
  live <- function(f) q(sprintf("SELECT pg_get_functiondef('basketball_test.%s'::regproc) AS d", f))$d
  s <- paste(c(paste0(live("win_prob_mu"), ";"), m, paste0(live("player_wpa"), ";")), collapse = "\n")
  for (f in c("win_prob_model", "win_prob_mu(", "win_prob_value(", "wpa_state_value(", "win_prob_states(",
              "game_win_probability(", "player_wpa_plays(", "player_wpa("))
    s <- fixed_sub(s, paste0("basketball_test.", f), paste0("wp_dry.", f))
  s <- paste("CREATE SCHEMA wp_dry;",
             "CREATE TABLE wp_dry.win_prob_model AS SELECT * FROM basketball_test.win_prob_model;", s, sep = "\n")
  if (!is.null(fit)) {
    p <- fit$p
    s <- paste0(s, "\nUPDATE wp_dry.win_prob_model SET active = FALSE;\n",
      sprintf("INSERT INTO wp_dry.win_prob_model (fit_id, fitted_on, seasons, games, possession_states, sigma, c_seconds,
  home_advantage, home_advantage_euro, rating_weight, rating_shrink_poss, rating_min_games, ball_value, steal_value, checks, active, created_at)
VALUES ((SELECT max(fit_id) + 1 FROM wp_dry.win_prob_model), current_date, '%s', %d, %d, %.17g, %.17g, %.17g, %.17g, %.17g, %.17g, 3, %.17g, %.17g, 'dry run', TRUE, now());\n",
        fit$seasons, as.integer(fit$games), as.integer(fit$states), p[["sigma"]], p[["c"]], p[["h"]], p[["he"]],
        p[["k"]], p[["K"]], p[["b"]], p[["sv"]]))
  }
  s
}

if (!is.na(arg("--sql"))) {
  fit <- if (is.na(arg("--fit"))) NULL else readRDS(arg("--fit"))
  writeLines(dry_sql(fit), arg("--sql"), useBytes = TRUE)
  cat("wrote", arg("--sql"), if (!is.null(fit)) sprintf("with fit sigma %.3f c %.2f b %.4f steal %.4f", fit$p[["sigma"]], fit$p[["c"]], fit$p[["b"]], fit$p[["sv"]]), "\n")
} else if (!is.na(arg("--dump"))) {
  x("BEGIN")
  tryCatch({
    x("SET LOCAL statement_timeout = '1200s'"); x("SET LOCAL work_mem = '128MB'")
    x(dry_sql())
    st <- do.call(rbind, lapply(c("il", "euro"), function(lg) {
      t0 <- Sys.time(); s <- q("SELECT $1::text AS league, s.* FROM wp_dry.win_prob_states($1, NULL) s", list(lg))
      cat(sprintf("%-4s %d states, %d after a steal (%.1f%% of possessions), %.0fs\n", lg, nrow(s), sum(s$after_steal),
                  100 * mean(s$after_steal[!s$is_final]), as.numeric(difftime(Sys.time(), t0, units = "secs"))))
      s
    }))
    saveRDS(st, arg("--dump")); cat("saved", arg("--dump"), "\n")
  }, finally = { x("ROLLBACK"); cat("rolled back\n") })
} else if ("--apply" %in% args) {
  confirm <- identical(Sys.getenv("CONFIRM_WIN_PROB_STEAL", "0"), "1")
  cat("mode:", if (confirm) "APPLY (commits)" else "DRY RUN (rolls back)", "\n")
  x("BEGIN"); ok <- FALSE
  tryCatch({
    x("SET LOCAL lock_timeout = '5s'"); x("SET LOCAL statement_timeout = '120s'")
    pick <- list(il = q("SELECT game_id FROM basketball_test.final_schedule_mv WHERE is_home ORDER BY game_id DESC LIMIT 3")$game_id,
                 euro = q("SELECT game_id FROM euroleague.final_schedule WHERE is_home ORDER BY game_id DESC LIMIT 3")$game_id)
    rows <- function() lapply(names(pick), function(lg) do.call(rbind, lapply(pick[[lg]], function(g)
      q("SELECT * FROM basketball_test.game_win_probability($1, $2)", list(lg, g)))))
    plays <- function() lapply(names(pick), function(lg) do.call(rbind, lapply(pick[[lg]], function(g)
      q("SELECT * FROM basketball_test.player_wpa_plays($1, $2)", list(lg, g)))))
    b1 <- rows(); b2 <- plays()
    x(paste(readLines(MIGRATION, encoding = "UTF-8", warn = FALSE), collapse = "\n"))
    if (!identical(b1, rows())) stop("game_win_probability() changed")
    if (!identical(b2, plays())) stop("player_wpa_plays() changed")
    cat("  ok    6 games: game_win_probability() and player_wpa_plays() identical\n")
    g <- q("SELECT has_function_privilege('app_readonly', 'basketball_test.win_prob_states(text, integer[])', 'EXECUTE')
                AND has_function_privilege('app_readonly', 'basketball_test.game_win_probability(text, integer)', 'EXECUTE')
                AND has_function_privilege('app_readonly', 'basketball_test.player_wpa(text, integer)', 'EXECUTE') AS ok")$ok
    if (!isTRUE(g)) stop("app_readonly lost EXECUTE")
    cat("  ok    app_readonly keeps EXECUTE\n")
    ok <- TRUE
  }, error = function(e) cat("FAILED:", conditionMessage(e), "\n"))
  if (ok && confirm) { x("COMMIT"); cat("COMMITTED\n") } else { x("ROLLBACK"); cat("rolled back\n") }
  if (!ok) quit(status = 1)
} else stop("usage: --sql FILE [--fit RDS] | --dump FILE | --apply")
