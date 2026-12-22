# Segment clock fill without the planner mask: each segment's start and each
# game's end are read off the same pass over the plays instead of re-reading
# the table and joining back on the play id, and SET enable_nestloop = off is
# dropped (basketball_test.refresh_segment_clock_fields_for_games,
# sql/functions/refresh_segment_clock_fields_for_games.sql).
# Rules 2 and 7 of docs/sql_query_rules.md.
#
#   Rscript scripts/apply_segment_clock_fill.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back:
# the old (origin/main) and new functions are created in pg_temp, each
# updating its own pg_temp copy of the set's rows of
# df_pts_poss_lineups_longer_mv, and the copies are compared row for row. The
# whole table is compared read-only, as the rows the UPDATE would write. Never
# writes a live table.
#
# CONFIRM_SEGMENT_CLOCK_FILL=1 then replaces the live function, only if every
# gate passed (same signature, grants kept, the setting gone; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/refresh_segment_clock_fields_for_games.sql"
fn <- "basketball_test.refresh_segment_clock_fields_for_games("
tab <- "basketball_test.df_pts_poss_lineups_longer_mv"
read_sql <- function(t) gsub("\r", "", paste(t, collapse = "\n"))
new_sql <- read_sql(readLines(F, warn = FALSE, encoding = "UTF-8"))
old_sql <- read_sql(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE))
stopifnot(grepl(fn, new_sql, fixed = TRUE), grepl(fn, old_sql, fixed = TRUE), !identical(new_sql, old_sql),
          !grepl("\nSET enable_nestloop", new_sql, fixed = TRUE))
in_temp <- function(sql, tag) {
  sql <- sub(fn, sprintf("pg_temp.sc_refresh_%s(", tag), sql, fixed = TRUE)
  gsub(tab, sprintf("pg_temp.sc_%s", tag), sql, fixed = TRUE)
}
# The rows the UPDATE would write, as a SELECT over the live table.
as_select <- function(sql, ids) {
  body <- regmatches(sql, regexpr("(?s)  WITH action_grain AS \\(.*?    AND \\(game_ids IS NULL OR d.game_id = ANY\\(game_ids\\)\\);", sql, perl = TRUE))
  body <- sub("(?s)  UPDATE basketball_test.df_pts_poss_lineups_longer_mv d\n  SET.*?  FROM ordered_actions oa",
    paste("  SELECT d.game_id, d.team_id, d.id, d.type_lineup, oa.event_elapsed_seconds, oa.clock_regression_seconds,",
          "sd.segment_start_elapsed_seconds, sd.segment_end_elapsed_seconds, sd.segment_seconds",
          "FROM basketball_test.df_pts_poss_lineups_longer_mv d, ordered_actions oa"), body, perl = TRUE)
  sub(";$", "", gsub("game_ids", ids, body, fixed = TRUE))
}

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '600s'")
run(in_temp(old_sql, "old")); run(in_temp(new_sql, "new"))
latest <- function(k) sprintf("ARRAY(SELECT game_id FROM basketball_test.etl_processed_games ORDER BY processed_at DESC, game_id DESC LIMIT %d)::int4[]", k)
sets <- list(list("game 482", "ARRAY[482]::int4[]"), list("latest 20 games", latest(20)),
             list("latest 100 games", latest(100)))
for (r in sets) {
  res <- list()
  for (tag in c("old", "new")) {
    run(sprintf("DROP TABLE IF EXISTS pg_temp.sc_%s", tag))
    run(sprintf("CREATE TEMP TABLE sc_%s AS SELECT * FROM %s WHERE game_id = ANY(%s)", tag, tab, r[[2]]))
    run(sprintf("ANALYZE pg_temp.sc_%s", tag))
    t0 <- Sys.time()
    n <- q("SELECT pg_temp.sc_refresh_%s(%s) AS n", tag, r[[2]])$n
    res[[tag]] <- list(n = n, s = as.numeric(difftime(Sys.time(), t0, units = "secs")))
  }
  gate(res$old$n == res$new$n && res$new$n > 0, sprintf("%s: both update %s rows", r[[1]], res$new$n))
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.sc_old EXCEPT ALL SELECT * FROM pg_temp.sc_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.sc_new EXCEPT ALL SELECT * FROM pg_temp.sc_old) x")$n
  gate(d1 == 0 && d2 == 0, sprintf("%s: %s old-only, %s new-only", r[[1]], d1, d2))
  cat(sprintf("       %s: old %.1f s -> new %.1f s\n", r[[1]], res$old$s, res$new$s))
}
run("SET LOCAL enable_nestloop = on")  # the old body's own setting does not finish the whole table
o <- as_select(old_sql, "NULL::int4[]"); n <- as_select(new_sql, "NULL::int4[]")
d1 <- q("SELECT count(*) n FROM ((%s) EXCEPT ALL (%s)) x", o, n)$n
d2 <- q("SELECT count(*) n FROM ((%s) EXCEPT ALL (%s)) x", n, o)$n
gate(d1 == 0 && d2 == 0, sprintf("whole table, rows the UPDATE writes: %s old-only, %s new-only", d1, d2))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_SEGMENT_CLOCK_FILL"), "1")) quit(status = 0L)

sig <- "basketball_test.refresh_segment_clock_fields_for_games(int4[])"
acl0 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_sql)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0$a, acl1$a) || !is.na(acl1$c)) { run("ROLLBACK"); stop("grants changed or a setting remains - rolled back") }
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged, was", acl0$c, "now no settings\n")
