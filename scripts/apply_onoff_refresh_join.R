# On/Off default table refresh: add each lineup's events up once before its
# players join (basketball_test.refresh_onoff_default_for_games,
# sql/functions/refresh_onoff_default_for_games.sql). Rule 2/3 of
# docs/sql_query_rules.md: the old step joined every event to every player
# paired with its lineup, on the lineup key alone.
#
#   Rscript scripts/apply_onoff_refresh_join.R
#
# Dry run by default, in one REPEATABLE READ transaction that is rolled back:
# the old (HEAD) and new functions are created in pg_temp, each writing to its
# own pg_temp copy of onoff_default_mv, run on every season and on a two-game
# set, and compared row for row. Never writes a live table.
#
# CONFIRM_ONOFF_REFRESH_JOIN=1 then replaces the live function, only if every
# gate passed (same signature, so grants are kept; checked).
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
readRenviron("etl/.Renviron")
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
run <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
q <- function(...) dbGetQuery(con, sprintf(...), immediate = TRUE)
failed <- 0L
gate <- function(ok, what) { cat(if (isTRUE(ok)) "ok    " else "FAILED", what, "\n"); if (!isTRUE(ok)) failed <<- failed + 1L }

F <- "sql/functions/refresh_onoff_default_for_games.sql"
read_sql <- function(t) gsub("\r", "", paste(t, collapse = "\n"))
new_sql <- read_sql(readLines(F, warn = FALSE, encoding = "UTF-8"))
old_sql <- read_sql(system2("git", c("show", paste0("origin/main:", F)), stdout = TRUE))
fn <- "basketball_test.refresh_onoff_default_for_games("
tab <- "basketball_test.onoff_default_mv"
stopifnot(grepl(fn, new_sql, fixed = TRUE), grepl(fn, old_sql, fixed = TRUE), !identical(new_sql, old_sql))
in_temp <- function(sql, tag) {
  sql <- sub(fn, sprintf("pg_temp.oo_refresh_%s(", tag), sql, fixed = TRUE)
  gsub(tab, sprintf("pg_temp.oo_%s", tag), sql, fixed = TRUE)
}

run("BEGIN ISOLATION LEVEL REPEATABLE READ")
run("SET LOCAL statement_timeout = '600s'")
for (tag in c("old", "new")) {
  run(sprintf("CREATE TEMP TABLE oo_%s (LIKE %s INCLUDING DEFAULTS)", tag, tab))
  run(in_temp(if (tag == "old") old_sql else new_sql, tag))
}
call <- function(tag, ids) {
  t0 <- Sys.time()
  n <- q("SELECT pg_temp.oo_refresh_%s(%s) AS n", tag, ids)$n
  list(n = n, s = as.numeric(difftime(Sys.time(), t0, units = "secs")))
}
same <- function(what) {
  d1 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.oo_old EXCEPT ALL SELECT * FROM pg_temp.oo_new) x")$n
  d2 <- q("SELECT count(*) n FROM (SELECT * FROM pg_temp.oo_new EXCEPT ALL SELECT * FROM pg_temp.oo_old) x")$n
  n <- q("SELECT count(*) n FROM pg_temp.oo_new")$n
  gate(d1 == 0 && d2 == 0 && n > 0, sprintf("%s: %s rows, %s old-only, %s new-only", what, n, d1, d2))
}
for (r in list(list("every season", "NULL::int4[]"),
               list("two 2026-27 games (480, 478)", "ARRAY[480, 478]::int4[]"))) {
  run("TRUNCATE pg_temp.oo_old, pg_temp.oo_new")
  o <- call("old", r[[2]]); n <- call("new", r[[2]])
  gate(o$n == n$n, sprintf("%s: both insert %s rows", r[[1]], n$n))
  same(r[[1]])
  cat(sprintf("       %s: old %.1f s -> new %.1f s\n", r[[1]], o$s, n$s))
}
live <- q("SELECT count(*) n FROM (SELECT * FROM %s EXCEPT ALL SELECT * FROM pg_temp.oo_new WHERE \"Year\" IN (SELECT \"Year\" FROM pg_temp.oo_new)) x WHERE \"Year\" = 2027", tab)$n
cat(sprintf("       (2026-27 live rows not reproduced by the new function: %s; nonzero only if the table is stale)\n", live))
run("ROLLBACK")

if (failed > 0L) { cat(failed, "gate(s) FAILED - nothing applied\n"); quit(status = 1L) }
cat("every gate passed - rolled back\n")
if (!identical(Sys.getenv("CONFIRM_ONOFF_REFRESH_JOIN"), "1")) quit(status = 0L)

sig <- "basketball_test.refresh_onoff_default_for_games(int4[])"
acl0 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
run("BEGIN")
run("SET LOCAL lock_timeout = '5s'")
run(new_sql)
acl1 <- q("SELECT proacl::text a, proconfig::text c FROM pg_proc WHERE oid = '%s'::regprocedure", sig)
if (!identical(acl0, acl1)) { run("ROLLBACK"); stop("grants or settings changed - rolled back") }
run("COMMIT")
cat("APPLIED:", sig, "replaced, grants unchanged\n")
