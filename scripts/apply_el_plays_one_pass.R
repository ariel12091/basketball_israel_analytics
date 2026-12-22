# EuroLeague migration 073: the plays insert of refresh_actions_consumer_candidates
# in passes over the plays, with no join between per-play steps
# (euroleague/sql/073_plays_one_pass.sql).
#
#   Rscript scripts/apply_el_plays_one_pass.R
#
# Dry run by default. In one transaction that is rolled back: the new function is
# created in pg_temp and run on the latest 3 games of each competition, the way a
# load calls it; both tables it writes (segments and plays, free-throw credit
# included) must come out row-for-row as they are stored. It writes those games'
# rows inside the transaction, so it holds their row locks until the ROLLBACK
# (seconds). Not while a load is running. Run the Supabase Overview workflow first.
#
# CONFIRM_EL_PLAYS_ONE_PASS=1 then replaces the live function, only if every gate
# passed and its grants are unchanged. Rollback: 073_plays_one_pass_before.sql.
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

sql <- gsub("\r", "", paste(readLines("euroleague/sql/073_plays_one_pass.sql", warn = FALSE, encoding = "UTF-8"), collapse = "\n"))
fn <- regmatches(sql, regexpr("(?s)CREATE OR REPLACE FUNCTION euroleague\\.refresh_actions_consumer_candidates\\(game_ids bigint\\[\\]\\).*?\\$function\\$\\s*;", sql, perl = TRUE))
stopifnot(length(fn) == 1L, !grepl("\\b(DROP|TRUNCATE|ALTER)\\b", fn))
fn_temp <- sub("FUNCTION euroleague.refresh_actions_consumer_candidates(", "FUNCTION pg_temp.refresh_actions_consumer_candidates(", fn, fixed = TRUE)

# Row images without derived_at (now() at write time).
img <- function(tbl, ids) sprintf("SELECT to_jsonb(t) - 'derived_at' r FROM euroleague.%s t WHERE game_id = ANY(%s)", tbl, ids)
diff <- function(a, b) q("SELECT (SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) x) + (SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) y) n", a, b, b, a)$n

run("BEGIN"); run("SET LOCAL statement_timeout = '300s'"); run("SET LOCAL lock_timeout = '5s'")
run(fn_temp)
for (comp in c("E", "U")) {
  g <- q("SELECT game_id FROM euroleague.schedule WHERE competition = '%s' AND game_id IN (SELECT game_id FROM euroleague.action_team_context_actions) ORDER BY scheduled_at DESC, game_id DESC LIMIT 3", comp)$game_id
  if (!length(g)) { gate(FALSE, sprintf("%s: no loaded games", comp)); next }
  ids <- sprintf("ARRAY[%s]::bigint[]", paste(format(g, scientific = FALSE, trim = TRUE), collapse = ","))
  for (t in c("matchup_segments_actions", "action_team_context_actions"))
    run(sprintf("CREATE TEMP TABLE before_%s_%s AS %s", comp, t, img(t, ids)))
  t0 <- Sys.time(); n <- q("SELECT pg_temp.refresh_actions_consumer_candidates(%s) n", ids)$n
  secs <- as.numeric(difftime(Sys.time(), t0, units = "secs"))
  for (t in c("matchup_segments_actions", "action_team_context_actions")) {
    stored <- q("SELECT count(*) n FROM before_%s_%s", comp, t)$n
    gate(stored > 0 && diff(img(t, ids), sprintf("SELECT r FROM before_%s_%s", comp, t)) == 0,
      sprintf("%s games %s: %s rewritten row-for-row (%d rows)", comp, paste(g, collapse = ","), t, as.integer(stored)))
  }
  cat(sprintf("       %s: the new writer took %.1f s for 3 games (%d play rows)\n", comp, secs, as.integer(n)))
}
run("ROLLBACK"); cat(if (failed) paste(failed, "gate(s) FAILED") else "every gate passed", "- rolled back\n")
if (failed) quit(status = 1)
if (!identical(Sys.getenv("CONFIRM_EL_PLAYS_ONE_PASS"), "1")) quit(status = 0)

acl <- function() q("SELECT proacl::text a, prosecdef, proconfig::text c FROM pg_proc WHERE oid = 'euroleague.refresh_actions_consumer_candidates(bigint[])'::regprocedure")
run("BEGIN"); run("SET LOCAL lock_timeout = '5s'"); run("SET LOCAL statement_timeout = '60s'")
before <- acl(); run(fn)
if (!identical(before, acl())) { run("ROLLBACK"); stop("not committed: grants or settings changed") }
run("COMMIT"); cat("APPLIED: euroleague.refresh_actions_consumer_candidates replaced, grants unchanged\n")
