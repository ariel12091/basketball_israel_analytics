# The rating walk returns each credit's own action row (source_action_id) and
# player_rating_credits() of both leagues stops searching for it
# (docs/sql_query_rules.md rules 2, 4, 5 and 6). No stored number changes, so
# nothing is re-rated.
#
#   Rscript scripts/apply_rating_credit_rows.R          prints what it would do
#   CONFIRM_CREDIT_ROWS=1 Rscript scripts/apply_rating_credit_rows.R   applies
#
# One transaction. Before committing it compares the credits of the newest games
# with the stored per-game rows; a difference undoes everything. The walk gains
# a column, so it is dropped and created again: its grants are restated here and
# compared with those before.
# Rollback: the previous player_rating_plays.sql and player_rating_credits.sql
# from git, and player_rating_credits from euroleague/sql/074_player_rating.sql.
# Connects as the ETL role on port 5432 (etl/.Renviron).
readRenviron("etl/.Renviron")
suppressPackageStartupMessages({ library(DBI); library(RPostgres) })
con <- dbConnect(Postgres(), host = Sys.getenv("PG_HOST"), port = 5432L, dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"), password = Sys.getenv("PG_PASS"), sslmode = "require", bigint = "numeric")
q <- function(sql) dbGetQuery(con, sql)
x <- function(sql) invisible(dbExecute(con, sql, immediate = TRUE))
files <- c("sql/functions/player_rating_plays.sql", "sql/functions/player_rating_credits.sql",
           "euroleague/sql/076_rating_credit_rows.sql")
acls <- function() q("SELECT p.oid::regprocedure::text AS fn, pg_get_userbyid(p.proowner) AS owner,
    (SELECT string_agg(a::text, ',' ORDER BY a::text) FROM unnest(p.proacl) a) AS acl
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE n.nspname IN ('basketball_test', 'euroleague') AND p.proname IN ('player_rating_plays', 'player_rating_credits') ORDER BY 1")
# the new credits of the newest games against what is stored for them
differences <- function(fn, stored, row_col, cast) q(sprintf("
  WITH g AS (SELECT DISTINCT game_id FROM %2$s ORDER BY game_id DESC LIMIT 5),
  n AS (SELECT c.game_id, c.team_id, c.%3$s AS a, sum(c.val_raw) AS v, sum(c.lev_raw) AS l, sum(c.val_abs) AS b
          FROM %1$s((SELECT array_agg(game_id::%4$s) FROM g)) c GROUP BY 1, 2, 3),
  o AS (SELECT s.game_id, s.team_id, s.%3$s AS a, s.val_raw AS v, s.lev_raw AS l, s.val_abs AS b
          FROM %2$s s JOIN g USING (game_id) WHERE s.val_abs > 0 OR s.val_raw <> 0)
  SELECT count(*) AS n, count(*) FILTER (WHERE o.a IS NULL OR n.a IS NULL OR abs(n.v - o.v) > 1e-9
                                            OR abs(n.l - o.l) > 1e-9 OR abs(n.b - o.b) > 1e-9) AS bad
    FROM n FULL JOIN o ON o.game_id = n.game_id AND o.team_id = n.team_id AND o.a = n.a", fn, stored, row_col, cast))
cat("Files:", paste(files, collapse = ", "), "\n")
if (Sys.getenv("CONFIRM_CREDIT_ROWS") != "1") {
  cat("Dry run: nothing changed. Set CONFIRM_CREDIT_ROWS=1 to apply.\n")
} else {
  before <- acls()
  x("BEGIN")
  tryCatch({
    x("SET LOCAL lock_timeout = '10s'")
    x("SET LOCAL statement_timeout = '2min'")
    for (f in files) x(paste(readLines(f, warn = FALSE), collapse = "\n"))
    stopifnot("owners or grants changed" = identical(before, acls()))
    d <- rbind(differences("basketball_test.player_rating_credits", "basketball_test.player_stats_actions_by_game", "action_id", "int4"),
               differences("euroleague.player_rating_credits", "euroleague.player_rating_actions", "source_event_order", "bigint"))
    print(d)
    stopifnot("nothing was compared" = all(d$n > 0), "a credit differs from the stored one" = all(d$bad == 0))
    x("COMMIT")
  }, error = function(e) { x("ROLLBACK"); stop(e) })
  cat("Applied and checked\n")
}
dbDisconnect(con)
