# Apply sql/migrations/2026-12-21_win_prob_states_one_game.sql: a faster
# win_prob_states() that must return the same rows.
#
# Dry run by default: every gate, then ROLLBACK. Set
# CONFIRM_WIN_PROB_ONE_GAME=1 to COMMIT. Two sessions run side by side: "live"
# reads the committed function while "new" holds the uncommitted one in its
# transaction, which other sessions cannot see. Gates: every game of both
# leagues ('euro' = EuroLeague and EuroCup) has an identical set of states,
# grants stay, and single games read faster. An ETL commit in between can only
# fail the gate. No number changes, so the data version is not advanced.
confirm <- identical(Sys.getenv("CONFIRM_WIN_PROB_ONE_GAME", "0"), "1")
MIGRATION <- normalizePath("sql/migrations/2026-12-21_win_prob_states_one_game.sql")
ENV_FILE <- normalizePath("etl/.Renviron")
cl <- parallel::makePSOCKcluster(2)
parallel::clusterExport(cl, c("MIGRATION", "ENV_FILE"))
invisible(parallel::clusterEvalQ(cl, {
  readRenviron(ENV_FILE)
  suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
  con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
    user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
  q <- function(sql) dbGetQuery(con, sql, immediate = TRUE)
  x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
  # One fingerprint per game over every column of every row.
  states <- function(lg) q(sprintf(
    "SELECT s.game_id, count(*) AS n, md5(string_agg(s::text, '|' ORDER BY s.possession_no, s::text)) AS h
       FROM basketball_test.win_prob_states('%s', NULL) s GROUP BY 1 ORDER BY 1", lg))
  one_ms <- function(fn, g) median(vapply(1:3, function(i) {
    p <- q(sprintf("EXPLAIN (ANALYZE, TIMING OFF) SELECT * FROM basketball_test.%s('euro', %d)", fn, as.integer(g)))[[1]]
    as.numeric(sub(".*Execution Time: ([0-9.]+) ms.*", "\\1", grep("Execution Time", p, value = TRUE)))
  }, 0))
  granted <- function() q("SELECT has_function_privilege('app_readonly', 'basketball_test.win_prob_states(text, integer[])', 'EXECUTE') AS ok")$ok
  x("BEGIN")
  x("SET LOCAL lock_timeout = '5s'"); x("SET LOCAL statement_timeout = '240s'"); x("SET LOCAL work_mem = '128MB'")
  NULL
}))
live <- cl[1]; new <- cl[2]
on_node <- function(node, f, ...) parallel::clusterCall(node, f, ...)[[1]]
gate <- function(ok, label) { cat(if (isTRUE(ok)) "  ok    " else "  FAILED", label, "\n"); if (!isTRUE(ok)) failed <<- c(failed, label) }
failed <- character(0)

cat("mode:", if (confirm) "APPLY (commits)" else "DRY RUN (rolls back)", "\n")
done <- FALSE
tryCatch({
  on_node(new, function() x(paste(readLines(MIGRATION, encoding = "UTF-8", warn = FALSE), collapse = "\n")))
  s <- parallel::clusterApply(cl, 1:2, function(i) list(il = states("il"), euro = states("euro")))
  for (lg in c("il", "euro")) {
    a <- s[[1]][[lg]]; b <- s[[2]][[lg]]
    gate(nrow(a) > 0 && identical(a, b), sprintf("%s: every row is identical (%d games, %d rows)", lg, nrow(a), sum(a$n)))
  }
  gate(on_node(live, function() granted()) && on_node(new, function() granted()), "app_readonly keeps EXECUTE")
  games <- tail(s[[1]]$euro$game_id, 3)
  for (f in c("game_win_probability", "player_wpa_plays")) {
    ms <- vapply(list(live, new), function(n) median(on_node(n, function(f, g) vapply(g, function(k) one_ms(f, k), 0), f, games)), 0)
    cat(sprintf("  %s, one game: %.0f -> %.0f ms\n", f, ms[1], ms[2]))
    if (f == "game_win_probability") gate(ms[2] < ms[1] / 3, "one game reads at least 3x faster")
  }
  if (length(failed)) stop("gates failed: ", paste(failed, collapse = "; "))
  done <- TRUE
}, finally = {
  on_node(live, function() x("ROLLBACK"))
  if (done && confirm) { on_node(new, function() x("COMMIT")); cat("\nCOMMITTED\n") }
  else { on_node(new, function() x("ROLLBACK")); cat("\nROLLED BACK, nothing changed\n") }
  parallel::stopCluster(cl)
})
