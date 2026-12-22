# Team Ratings season view from the per-game counts: team_ppp_ratings_mv
# (sql/materialized_views/team_ppp_ratings_mv.sql) adds up
# basketball_test.team_rating_counts_by_game instead of re-reading every play
# of every season each night (~70 MB of temp files at the server's default
# work_mem, 2026-12-22). The nightly load now refreshes it after that table
# and before the preset cache (etl/etl_full.R). Rules 4 and 5 of
# docs/sql_query_rules.md.
#
#   Rscript scripts/apply_team_ppp_view_sum.R
#
# Dry run by default, rolled back, at the server's default work_mem: the new
# definition's rows and column types are compared with the live view and with
# the live (old) definition run fresh; temp written and time come from
# EXPLAIN ANALYZE. Never writes.
#
# CONFIRM_TEAM_PPP_VIEW_SUM=1 then, only if every gate passed, drops and
# recreates the view in one transaction (no view depends on it), restores its
# exact grants, and requires the same rows, column types, index and access list.
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

V <- "basketball_test.team_ppp_ratings_mv"
file_sql <- gsub("\r", "", paste(readLines("sql/materialized_views/team_ppp_ratings_mv.sql", warn = FALSE), collapse = "\n"))
new_body <- sub("(?s)^.*?\\nAS (WITH base AS .*?)\\nWITH DATA;.*$", "\\1", file_sql, perl = TRUE)
stopifnot(startsWith(new_body, "WITH base AS"), grepl("team_rating_counts_by_game", new_body, fixed = TRUE))
stmts <- trimws(strsplit(sub("(?s)^.*?(CREATE MATERIALIZED VIEW)", "\\1", file_sql, perl = TRUE), ";\\s*\\n")[[1]])
stmts <- sub("(?s)^(--[^\n]*\n\\s*)+", "", stmts, perl = TRUE)
stmts <- sub(";\\s*$", "", stmts[nzchar(stmts)])
stopifnot(length(stmts) == 2L, startsWith(stmts[1], "CREATE MATERIALIZED VIEW"), startsWith(stmts[2], "CREATE INDEX"))
tw <- function(js) { m <- regmatches(js, regexpr('"Temp Written Blocks": [0-9]+', js)); if (length(m)) as.numeric(sub(".*: ", "", m)) * 8 / 1024 else 0 }
et <- function(js) as.numeric(sub('(?s).*"Execution Time": ([0-9.]+).*', "\\1", js, perl = TRUE)) / 1000
types <- function(rel) q("SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod), ', ' ORDER BY attnum) t FROM pg_attribute WHERE attrelid = '%s'::regclass AND attnum > 0 AND NOT attisdropped", rel)$t
state <- function() q("SELECT c.relacl::text acl, (SELECT string_agg(indexdef, '; ') FROM pg_indexes WHERE schemaname = 'basketball_test' AND tablename = 'team_ppp_ratings_mv') idx FROM pg_class c WHERE c.oid = '%s'::regclass", V)

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '600s'"); run("RESET work_mem"); run("SET LOCAL search_path = basketball_test, public")
old_body <- q("SELECT definition FROM pg_matviews WHERE schemaname = 'basketball_test' AND matviewname = 'team_ppp_ratings_mv'")$definition
old_body <- sub(";\\s*$", "", old_body)
o <- q("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) %s", old_body)[[1]]
n <- q("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) %s", new_body)[[1]]
run(sprintf("CREATE TEMP TABLE tpr_new AS %s", new_body))
run(sprintf("CREATE TEMP TABLE tpr_old AS %s", old_body))
gate(identical(types("pg_temp.tpr_new"), types(V)), "column names and types equal the live view's")
for (other in c("pg_temp.tpr_old", V)) {
  r <- q("SELECT (SELECT count(*) FROM pg_temp.tpr_new) n, (SELECT count(*) FROM %1$s) o,
          (SELECT count(*) FROM (SELECT * FROM pg_temp.tpr_new EXCEPT ALL SELECT * FROM %1$s) x) d1,
          (SELECT count(*) FROM (SELECT * FROM %1$s EXCEPT ALL SELECT * FROM pg_temp.tpr_new) x) d2", other)
  gate(r$n == r$o && r$n > 0 && r$d1 == 0 && r$d2 == 0,
       sprintf("against %s: %s rows, %s new-only, %s other-only", if (other == V) "the live view" else "the old definition run now", r$n, r$d1, r$d2))
}
cat(sprintf("       every season: old %.1f s, %.0f MB temp -> new %.2f s, %.0f MB temp\n", et(o), tw(o), et(n), tw(n)))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_TEAM_PPP_VIEW_SUM"), "1")) quit(status = 0L)

before <- state(); types0 <- types(V)
grantees <- q("SELECT DISTINCT a.grantee::regrole::text g FROM pg_class c, aclexplode(c.relacl) a WHERE c.oid = '%s'::regclass AND a.grantee <> c.relowner AND a.privilege_type = 'SELECT'", V)$g
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'"); run("SET LOCAL statement_timeout = '120s'"); run("SET LOCAL search_path = basketball_test, public")
run(sprintf("CREATE TEMP TABLE tpr_before ON COMMIT DROP AS SELECT * FROM %s", V))
run(sprintf("DROP MATERIALIZED VIEW %s", V))
for (s in stmts) run(s)
for (g in grantees) run(sprintf("GRANT SELECT ON %s TO %s", V, g))
after <- state()
r <- q("SELECT (SELECT count(*) FROM (SELECT * FROM pg_temp.tpr_before EXCEPT ALL SELECT * FROM %1$s) x) d1,
               (SELECT count(*) FROM (SELECT * FROM %1$s EXCEPT ALL SELECT * FROM pg_temp.tpr_before) x) d2", V)
ok <- identical(before, after) && identical(types0, types(V)) && r$d1 == 0 && r$d2 == 0
if (!ok) { run("ROLLBACK"); print(before); print(after); stop("rows, types, grants or index changed - rolled back") }
run("COMMIT")
cat("APPLIED:", V, "recreated; rows, column types, grants and index unchanged\n")
