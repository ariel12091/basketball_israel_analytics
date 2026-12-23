# =========================
# pgfig / pgnection
# =========================
library(DBI); library(RPostgres)
library(dplyr); library(dbplyr); library(tidyr)
library(purrr); library(jsonlite); library(lubridate)
library(janitor); library(digest); library(stringr)
library(pool)
source("etl/period_opening_anchors.R")
source("etl/lineup_coverage.R")
source("etl/pbp_source_fallback.R")
source("etl/possession_rules.R")

APP_ENV     <- Sys.getenv("APP_ENV", "test")     # "prod" or "test"
PROD_SCHEMA <- "basketball"
TEST_SCHEMA <- "basketball_test"
SCHEMA      <- if (APP_ENV == "prod") PROD_SCHEMA else TEST_SCHEMA


pg <- DBI::dbConnect(drv = Postgres(), 
                     host = Sys.getenv("PG_HOST"),
                     port = as.integer(Sys.getenv("PG_PORT", "6543")),  # pooled port recommended
                     dbname = Sys.getenv("PG_DB"),
                     user = Sys.getenv("PG_USER"),
                     password = Sys.getenv("PG_PASS"),
                     sslmode = Sys.getenv("PG_SSLMODE", "require"))


DBI::dbExecute(pg, paste0("SET search_path TO ", DBI::dbQuoteIdentifier(pg, "SCHEMA"), ", public;"))

# =========================
# Schema discovery & cloning (tables + constraints + indexes)
# =========================
table_exists <- function(pg, schema, table) {
  nrow(DBI::dbGetQuery(pg,
                       "SELECT 1 FROM information_schema.tables WHERE table_schema=$1 AND table_name=$2",
                       params = list(schema, table)
  )) > 0
}
get_table_cols <- function(pg, schema, table) {
  DBI::dbGetQuery(pg,
                  "SELECT column_name
       FROM information_schema.columns
      WHERE table_schema=$1 AND table_name=$2
      AND is_generated = 'NEVER'
      ORDER BY ordinal_position",
                  params = list(schema, table)
  )$column_name
}
get_pk_cols <- function(pg, schema, table) {
  DBI::dbGetQuery(pg,
                  "SELECT kcu.column_name
       FROM information_schema.table_constraints tc
       JOIN information_schema.key_column_usage kcu
         ON tc.constraint_name = kcu.constraint_name
        AND tc.table_schema     = kcu.table_schema
      WHERE tc.constraint_type = 'PRIMARY KEY'
        AND tc.table_schema=$1
        AND tc.table_name=$2
      ORDER BY kcu.ordinal_position",
                  params = list(schema, table)
  )$column_name
}
ensure_schema <- function(pg, schema) {
  DBI::dbExecute(pg, sprintf('CREATE SCHEMA IF NOT EXISTS "%s";', schema))
}
list_base_tables <- function(pg, schema) {
  DBI::dbGetQuery(pg, "
    SELECT table_name
    FROM information_schema.tables
    WHERE table_schema = $1
      AND table_type   = 'BASE TABLE'
    ORDER BY table_name;", params = list(schema)
  )$table_name
}

# Create table in target schema by cloning structure from source (no data)
clone_table_like <- function(pg, from_schema, to_schema, table) {
  if (!table_exists(pg, from_schema, table)) return(invisible(FALSE))
  if (table_exists(pg, to_schema, table))   return(invisible(TRUE))
  DBI::dbExecute(pg, sprintf(
    'CREATE TABLE "%s"."%s" (LIKE "%s"."%s" INCLUDING ALL);',
    to_schema, table, from_schema, table
  ))
  TRUE
}

# Copy PK/UNIQUE/CHECK/FK constraints from source -> target (skip if already present)
clone_constraints_from <- function(pg, from_schema, to_schema, table) {
  src <- DBI::dbGetQuery(pg, "
    SELECT c.pgname, pg_get_constraintdef(c.oid) AS pgdef, c.pgtype
    FROM pg_constraint c
    JOIN pg_namespace n ON n.oid = c.pgnamespace
    JOIN pg_class     cl ON cl.oid = c.pgrelid
    WHERE n.nspname = $1 AND cl.relname = $2
    ORDER BY c.pgtype DESC, c.pgname;",
                         params = list(from_schema, table)
  )
  if (!nrow(src)) return(invisible())
  
  tgt_existing <- DBI::dbGetQuery(pg, "
    SELECT c.pgname
    FROM pg_constraint c
    JOIN pg_namespace n ON n.oid = c.pgnamespace
    JOIN pg_class     cl ON cl.oid = c.pgrelid
    WHERE n.nspname = $1 AND cl.relname = $2;",
                                  params = list(to_schema, table)
  )$pgname
  
  for (i in seq_len(nrow(src))) {
    pgname <- src$pgname[i]
    pgdef  <- src$pgdef[i]
    if (pgname %in% tgt_existing) next
    # Recreate constraint on target
    sql <- sprintf('ALTER TABLE "%s"."%s" ADD constraint %s %s;',
                   to_schema, table, pgname, pgdef)
    DBI::dbExecute(pg, sql)
  }
  invisible()
}

# Copy indexes from source schema to target schema for given table
clone_indexes_from <- function(pg, from_schema, to_schema, table) {
  idx <- DBI::dbGetQuery(pg, "
    SELECT indexname, indexdef
    FROM pg_indexes
    WHERE schemaname = $1 AND tablename = $2;",
                         params = list(from_schema, table)
  )
  if (!nrow(idx)) return(invisible())
  for (i in seq_len(nrow(idx))) {
    def <- idx$indexdef[i]
    # rewrite ON schema.table to target schema.table (quoted or not)
    def2 <- sub(
      sprintf("\\bON\\s+(\"?%s\"?)\\.((\"?%s\"?))\\b", from_schema, table),
      sprintf('ON "%s"."%s"', to_schema, table),
      def, perl = TRUE
    )
    # make creation idempotent
    def2 <- sub("^CREATE UNIQUE INDEX", "CREATE UNIQUE INDEX IF NOT EXISTS", def2)
    def2 <- sub("^CREATE INDEX",        "CREATE INDEX IF NOT EXISTS",        def2)
    DBI::dbExecute(pg, def2)
  }
  invisible()
}

# Bootstrap test schema from prod (all current tables + constraints + indexes)
bootstrap_test_schema <- function(pg, prod_schema, test_schema, copy_indexes = TRUE) {
  ensure_schema(pg, test_schema)
  tbls <- list_base_tables(pg, prod_schema)
  for (t in tbls) {
    created <- clone_table_like(pg, prod_schema, test_schema, t)
    # Always ensure constraints and indexes parity (in case prod changed later)
    clone_constraints_from(pg, prod_schema, test_schema, t)
    if (copy_indexes) clone_indexes_from(pg, prod_schema, test_schema, t)
  }
}

if (APP_ENV != "prod") bootstrap_test_schema(pg, PROD_SCHEMA, TEST_SCHEMA, copy_indexes = TRUE)

# Ensure a table exists in current SCHEMA; if missing in test, clone from prod (with constraints + indexes)
ensure_table_like_from_prod <- function(pg, schema, prod_schema, table, clone_indexes = TRUE) {
  if (table_exists(pg, schema, table)) return(invisible(FALSE))  # nothing created now
  if (schema == prod_schema) stop(sprintf("Missing %s.%s in prod.", schema, table))
  if (!table_exists(pg, prod_schema, table)) {
    stop(sprintf("Source table %s.%s does not exist in prod.", prod_schema, table))
  }
  clone_table_like(pg, prod_schema, schema, table)
  clone_constraints_from(pg, prod_schema, schema, table)
  if (clone_indexes) clone_indexes_from(pg, prod_schema, schema, table)
  invisible(TRUE)  # created now
}

# =========================
# Stage-and-upsert (schema-driven; needs PK)
# =========================
upsert_by_like <- function(pg, schema = SCHEMA, table, df, manage_transaction = TRUE) {
  stopifnot(is.data.frame(df))
  # With manage_transaction = FALSE, the caller must own a surrounding transaction.
  # auto-create missing test table (and constraints + indexes) from prod
  ensure_table_like_from_prod(pg, schema, TEST_SCHEMA, table, clone_indexes = TRUE)
  
  if (!table_exists(pg, schema, table)) stop(sprintf("Target %s.%s does not exist.", schema, table))
  cols <- get_table_cols(pg, schema, table); if (!length(cols)) stop("No columns found.")
  pk   <- get_pk_cols(pg, schema, table);   if (!length(pk))   stop(sprintf("No PRIMARY KEY on %s.%s", schema, table))
  
  # Align df to DB columns (add missing as NA, drop extras, reorder)
  missing <- setdiff(cols, names(df)); if (length(missing)) df[missing] <- NA
  df <- df[, cols, drop = FALSE]
  
  stage <- sprintf("__stage_%s_%s_%s", table, Sys.getpid(), sample.int(1000000000L, 1L))
  q_stage  <- DBI::SQL(sprintf('"%s"."%s"', schema, stage))
  q_target <- DBI::SQL(sprintf('"%s"."%s"', schema, table))

  cols_csv    <- paste(sprintf('"%s"', cols), collapse = ", ")
  pk_csv      <- paste(sprintf('"%s"', pk),   collapse = ", ")
  updates_csv <- paste(sprintf('"%s" = EXCLUDED."%s"', setdiff(cols, pk), setdiff(cols, pk)), collapse = ", ")
  
  sql <- sprintf("
    INSERT INTO %s (%s)
    SELECT %s FROM %s
    ON CONFLICT (%s) DO UPDATE SET %s;",
                 q_target, cols_csv, cols_csv, q_stage, pk_csv, updates_csv
  )

  if (isTRUE(manage_transaction)) DBI::dbBegin(pg)
  tryCatch({
    DBI::dbExecute(pg, sprintf(
      'CREATE TABLE "%s"."%s" (LIKE "%s"."%s" INCLUDING ALL);',
      schema, stage, schema, table
    ))
    DBI::dbWriteTable(pg, name = q_stage, value = df, append = TRUE, row.names = FALSE)
    DBI::dbExecute(pg, sql)
    DBI::dbExecute(pg, sprintf('DROP TABLE %s;', q_stage))
    if (isTRUE(manage_transaction)) DBI::dbCommit(pg)
  }, error = function(e) {
    if (isTRUE(manage_transaction)) try(DBI::dbRollback(pg), silent = TRUE)
    stop(e)
  })
  invisible(TRUE)
}

# =========================
# Fetch & normalize JSON (archived link per your request)
# =========================
fetch_israel_schedule <- function() {
  raw <- jsonlite::read_json("https://basket.co.il/pbp/json/games_all.json?1752150490942")
  sched <- purrr::map(raw[[1]]$games, as.data.frame) |> list_rbind()
  sched |>
    mutate(
      game_id   = as.integer(ExternalID),
      game_date = suppressWarnings(lubridate::dmy(game_date_txt)),
      gn        = as.integer(GN),
      pbp_url   = paste0("https://stats.segevstats.com/realtimestat_heb/get_team_action.php?game_id=", ExternalID),
      box_url   = paste0("https://stats.segevstats.com/realtimestat_heb/get_team_score.php?game_id=", ExternalID)
    )
}
fetch_game_pbp <- function(game_id, pbp_url, expected = NULL, log_msg = message) {
  fetch_pbp_from_sources(game_id, pbp_url, clean_actions,
                         expected = expected, log_msg = log_msg)
}
fetch_game_box <- function(game_id, box_url, pbp = NULL) {
  embedded <- embedded_pbp_box(pbp, game_id)
  if (!is.null(embedded)) return(embedded)
  url <- as.character(box_url)[1]
  if (is.na(url) || !nzchar(url)) {
    url <- paste0("https://stats.segevstats.com/realtimestat_heb/get_team_score.php?game_id=", as.integer(game_id))
  }
  jsonlite::read_json(url, simplifyVector = TRUE)
}



# Known provider clock-stamp errors: a dead-ball substitution flurry stamped
# with the clock from the END of the period instead of its start. Diagnosed
# and offline-replay-verified 2026-09-14/15 -- see
# docs/game_398_399_misclocked_clock_fix_plan_2026-09-14.md and memory
# `project-game-398-misclocked-q2-etl-fix` for the full derivation. Applied
# in `apply_known_clock_corrections()` BEFORE `end_quarter_seconds_remaining`/
# `end_game_seconds_remaining` are derived from `quarter_time`, and ONLY if
# the feed still shows `wrong_quarter_time` at that exact (game_id, id) -- a
# provider-side fix to the feed makes the row a no-op (with a warning)
# instead of silently altering already-correct data. Live-window rows (ids
# 3980322-3980350) use a linear interpolation of real entry time between the
# first live play and the next correctly-clocked anchor; dead-ball rows are
# flat at the period's start value. Both derivations are reviewed in the
# offline replay, not re-derived here.
KNOWN_CLOCK_STAMP_CORRECTIONS <- tibble::tribble(
  ~game_id, ~id,      ~wrong_quarter_time, ~corrected_quarter_time, ~reason,
  398L, 3980298L, "00:28", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980299L, "00:28", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980300L, "00:27", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980301L, "00:26", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980302L, "00:26", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980303L, "00:24", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980304L, "00:23", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980305L, "00:23", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980306L, "00:22", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980307L, "00:21", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980309L, "00:17", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980310L, "00:16", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980311L, "00:13", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980312L, "00:12", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980313L, "00:10", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980315L, "00:01", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980316L, "00:00", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980317L, "00:00", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980318L, "00:00", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980319L, "00:00", "10:00", "Q2 dead-ball sub flurry stamped as end-of-quarter",
  398L, 3980322L, "00:00", "10:00", "Q2 live play resumes right at the dead-ball boundary",
  398L, 3980323L, "00:00", "09:58", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980324L, "00:00", "09:56", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980325L, "00:00", "09:46", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980327L, "00:00", "09:33", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980329L, "00:00", "09:19", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980330L, "00:00", "09:17", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980331L, "00:00", "09:13", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980333L, "00:00", "09:09", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980334L, "00:00", "09:04", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980335L, "00:00", "09:02", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980337L, "00:00", "08:59", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980338L, "00:00", "08:57", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980339L, "00:00", "08:53", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980340L, "00:00", "08:51", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980341L, "00:00", "08:51", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980343L, "00:00", "08:42", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980344L, "00:00", "08:37", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980346L, "00:00", "08:30", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980347L, "00:00", "08:26", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980348L, "00:00", "08:25", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980349L, "00:00", "08:22", "Q2 live-window linear interpolation to next correct anchor",
  398L, 3980350L, "00:00", "08:21", "Q2 live-window linear interpolation to next correct anchor",
  406L, 4060230L, "00:01", "10:00", "Q2 opening reset OUT stamped at the false period endpoint",
  406L, 4060231L, "00:01", "10:00", "Q2 opening reset OUT stamped at the false period endpoint",
  406L, 4060232L, "00:01", "10:00", "Q2 opening reset OUT stamped at the false period endpoint",
  406L, 4060233L, "00:00", "10:00", "Q2 opening reset OUT stamped at the false period endpoint",
  406L, 4060234L, "00:00", "10:00", "Q2 opening reset OUT stamped at the false period endpoint"
)

# Game 406's feed labels whole quarters wrongly (Q2 as Q3, Q3 as the first half
# of Q4), so no play sits in a quarter earlier than its neighbours' and the
# general rules below cannot see it. Game 62506: see its reason.
KNOWN_PERIOD_LABEL_CORRECTIONS <- tibble::tribble(
  ~game_id, ~min_id,   ~max_id,   ~wrong_quarter, ~corrected_quarter, ~reason,
  406L,     4060239L, 4060417L, 3L,             2L,                 "Provider Q3 is the complete Q2 action stream",
  406L,     4060419L, 4060590L, 4L,             3L,                 "Clocked first half of provider Q4 is the complete Q3 action stream",
  62506L,   625060512L, 625060514L, 2L,         3L,                 "And-one free throw and rebound of the Q2 00:30 basket, entered at Q3 05:07; no free id before half-time, so they stay where they were entered"
)

# Plays whose quarter goes backwards in action-id order. Lineups are matched on
# quarter and id, so such a play takes a wrong lineup or none, and none rolls
# the whole game back. The play it is linked to (parent_action_id) says which of
# the two is wrong:
#   1. No link, or the linked play is in the later quarter too: the LABEL is
#      wrong when the play's own quarter had already run past its clock and the
#      clock fits between its neighbours in the later quarter, give or take
#      LABEL_CLOCK_SLACK_SECONDS (402: a miss at 07:16 entered before a 07:17
#      rebound). Relabelled (402: 32 plays; 417: the ten Q3 opening substitutions, not the twenty Q2
#      ones beside them).
#   2. The linked play is in the labelled quarter: the label is right and the
#      scorer ENTERED the play late, so its id and clock are those of the moment
#      of entry. Moved to a free id beside the linked play, with its clock (462,
#      472, 62506). Never relabelled by clock: a late entry's clock always fits
#      the quarter it was entered in.
#   3. No link, and the clock is more than LATE_ENTRY_CLOCK_GAP_SECONDS away from
#      the plays it was entered between: the label and the clock are right and
#      the play was ENTERED late. Its clock is all that says
#      where it belongs: moved to the free ids between the plays around that
#      clock in its own quarter, with the late plays linked to it (482: a Q1
#      03:48 miss and its rebound, entered in the Q2 08:53 timeout). At its own
#      clock it goes before the first whistle -- foul, substitution, timeout
#      (477: a Q3 00:28 blocked shot, entered in Q4; at 00:28 a foul, a free
#      throw, four substitutions and the second free throw).
# Anything else is left alone. Free ids: those the feed gives to clock ticks,
# which clean_actions() drops, or skips. With none free the play stays, with a
# warning: if the coverage gate then rejects the game, add it to the table above.
# Scan of the 525 archived games, 2024-25 to 2026-27: 2026-12-14; rule 3 and the
# slack, 530 games, 2026-12-21: they change 482 and 402 only. The whistle at
# its own clock, 535 games, 2026-12-22: it changes 477 only.
LATE_ENTRY_MAX_ID_DISTANCE <- 25L
LABEL_CLOCK_SLACK_SECONDS <- 3
LATE_ENTRY_CLOCK_GAP_SECONDS <- 24

#' Plays of one game labelled with an earlier quarter than the one they are in.
#'
#' @param remaining seconds left in the period, one per row.
#' @return data.frame(index, quarter): the rows to relabel and their quarter.
mislabelled_quarter_plays <- function(id, quarter, remaining, type, parent_id,
                                      slack = LABEL_CLOCK_SLACK_SECONDS) {
  ord <- order(id)
  ord <- ord[!is.na(quarter[ord]) & !is.na(remaining[ord])]
  out <- data.frame(index = integer(0), quarter = integer(0))
  if (length(ord) < 3) return(out)
  q <- quarter[ord]
  r <- remaining[ord]
  at <- seq_along(ord)
  running <- cummax(q)
  back <- q < running
  if (!any(back)) return(out)
  trusted <- which(!back)
  slot <- findInterval(at, trusted)
  before <- trusted[slot]
  after <- trusted[slot + 1L]
  # How far the play's own quarter had run before a later one began.
  reached <- vapply(at, function(k) {
    own <- if (back[k]) r[!back & q == q[k] & at < k]
    if (length(own)) min(own) else Inf
  }, numeric(1))
  fits <- back & reached < r & !is.na(after) & q[after] == running &
    r[before] + slack >= r & r >= r[after] - slack
  parent <- match(parent_id[ord], id[ord])
  linked <- !is.na(parent_id[ord]) & parent_id[ord] != 0L & parent_id[ord] != id[ord]
  relabel <- fits & !linked
  fixed_q <- ifelse(relabel, running, q)
  relabel <- relabel | (fits & linked & !is.na(parent) & fixed_q[parent] == running)
  relabel <- which(relabel)
  data.frame(index = ord[relabel], quarter = as.integer(running[relabel]))
}

#' Relabel one game's mislabelled plays; only the quarter columns change.
relabel_mislabelled_quarters <- function(df, game_id_val) {
  if (!nrow(df)) return(df)
  remaining <- suppressWarnings(lubridate::period_to_seconds(lubridate::ms(df$quarter_time)))
  fixes <- mislabelled_quarter_plays(as.integer(df$id), as.integer(df$quarter), remaining,
                                     df$type, as.integer(df$parent_action_id))
  if (!nrow(fixes)) return(df)
  was <- as.integer(df$quarter[fixes$index])
  plays <- df$type[fixes$index] != "clock"
  message(sprintf(
    "Game %s: relabelled %d play(s) to the quarter their neighbours are in: %s",
    game_id_val, sum(plays),
    paste(sprintf("%s Q%d->Q%d", df$id[fixes$index], was, fixes$quarter)[plays], collapse = ", ")
  ))
  df$quarter[fixes$index] <- fixes$quarter
  for (col in intersect(c("parameters_current_quarter", "parameters_quarter"), names(df))) {
    same <- which(as.integer(df[[col]][fixes$index]) == was)
    df[[col]][fixes$index[same]] <- fixes$quarter[same]
  }
  df
}

#' Seconds left on a "mm:ss" clock.
pbp_clock_seconds <- function(x) {
  suppressWarnings(lubridate::period_to_seconds(lubridate::ms(x, quiet = TRUE)))
}

#' Free ids for an unlinked late play and the late plays linked to it (`n` in
#' all), by its clock: right before the first play of its quarter stamped later,
#' or the first whistle of its own clock (foul, substitution, timeout), which
#' came after it. A free throw stamped with its clock belongs to that whistle.
#'
#' @param id,quarter,remaining,type the plays that are where they belong.
#' @return n increasing ids, or integer(0) when they do not fit there.
free_ids_at_clock <- function(play_quarter, play_remaining, n, id, quarter, remaining, type) {
  own <- which(quarter == play_quarter & !is.na(remaining))
  same <- own[remaining[own] == play_remaining]
  whistle <- same[type[same] %in% c("substitution", "timeout", "quarter", "game", "foul")]
  stop_at <- if (length(whistle)) min(id[whistle]) else Inf
  before <- own[remaining[own] > play_remaining |
    (remaining[own] == play_remaining & id[own] < stop_at)]
  after <- setdiff(own, before)
  if (!length(before) || !length(after)) return(integer(0))
  from <- max(id[before]) + 1L
  to <- min(id[after]) - 1L
  # Clocks out of id order around the play: no one place for it.
  if (to < from) return(integer(0))
  free <- setdiff(seq.int(from, to), id)
  if (length(free) < n) return(integer(0))
  as.integer(utils::tail(free, n))
}

#' Plays of one game entered after their quarter was over.
#'
#' @return data.frame(index, new_id, quarter_time): the rows to move; new_id is
#'   NA when no id is free in the same stretch of play.
late_entered_plays <- function(id, quarter, quarter_time, type, parent_id,
                               max_distance = LATE_ENTRY_MAX_ID_DISTANCE,
                               clock_gap = LATE_ENTRY_CLOCK_GAP_SECONDS) {
  live <- order(id)
  live <- live[type[live] != "clock" & !is.na(quarter[live])]
  out <- data.frame(index = integer(0), new_id = integer(0), quarter_time = character(0))
  # A feed that repeats ids has no reliable order (clean_actions() rejects it).
  if (length(live) < 2 || anyDuplicated(id[live])) return(out)
  id <- id[live]
  quarter <- quarter[live]
  clock <- quarter_time[live]
  type <- type[live]
  parent_id <- parent_id[live]
  parent <- match(parent_id, id)
  back <- quarter < cummax(quarter)
  linked <- !is.na(parent) & parent != seq_along(id)
  late <- back & linked & quarter[parent] == quarter
  # Rule 3: no link, and a clock far from the moment of entry's.
  remaining <- pbp_clock_seconds(clock)
  on_time <- which(!back)
  slot <- findInterval(seq_along(id), on_time)
  entry_from <- remaining[on_time[pmax(slot, 1L)]]
  entry_to <- remaining[on_time[pmin(slot + 1L, length(on_time))]]
  alone <- back & (is.na(parent_id) | parent_id == 0L | parent_id == id) &
    !(type %in% c("substitution", "timeout", "quarter", "game")) &
    !is.na(remaining) & (remaining > entry_from + clock_gap | remaining < entry_to - clock_gap)
  alone[is.na(alone)] <- FALSE
  waiting <- late | alone
  reserved <- rep(NA_integer_, length(id))
  for (k in which(waiting)) {
    if (alone[k]) {
      family <- c(k, which(late & parent == k))
      placed <- !waiting
      ids <- free_ids_at_clock(quarter[k], remaining[k], length(family),
                               id[placed], quarter[placed], remaining[placed], type[placed])
      if (length(ids)) reserved[family] <- ids
    }
    # A play linked to an unlinked late one goes where that one went, or stays.
    if (alone[k] || (back[parent[k]] && !linked[parent[k]])) {
      out <- rbind(out, data.frame(index = live[k], new_id = reserved[k], quarter_time = clock[k]))
      if (!is.na(reserved[k])) {
        id[k] <- reserved[k]
        waiting[k] <- FALSE
      }
      next
    }
    # These end or decide a possession, so they follow every row of their play
    # and come before the next one. The others only need the play's lineup.
    follows <- type[k] %in% c("rebound", "block", "freeThrow", "foul")
    family <- which((id == parent_id[k] | parent_id %in% parent_id[k]) & !waiting)
    anchor <- if (follows) family[which.max(id[family])] else parent[k]
    at <- id[anchor]
    wall <- type %in% c("substitution", "quarter", "game") |
      (follows & type %in% c("shot", "freeThrow", "turnover", "rebound", "foul"))
    wall <- id[wall & !waiting]
    from <- if (type[k] == "assist") max(wall[wall < at], at - max_distance - 1L) + 1L else at + 1L
    to <- min(wall[wall > at], at + max_distance + 1L) - 1L
    free <- if (from <= to) setdiff(seq.int(from, to), id) else integer(0)
    # The nearest; after the play rather than before it on a tie.
    new_id <- if (length(free)) free[order(abs(free - at), free < at)][1] else NA_integer_
    out <- rbind(out, data.frame(index = live[k], new_id = as.integer(new_id), quarter_time = clock[anchor]))
    if (!is.na(new_id)) {
      id[k] <- as.integer(new_id)
      clock[k] <- clock[anchor]
      remaining[k] <- remaining[anchor]
      waiting[k] <- FALSE
    }
  }
  out
}

#' Move late-entered plays in one game's raw action rows. Links to a moved play
#' follow it to its new id.
move_late_entered_plays <- function(df, game_id_val) {
  if (!nrow(df)) return(df)
  moves <- late_entered_plays(as.integer(df$id), as.integer(df$quarter), df$quarter_time,
                              df$type, as.integer(df$parent_action_id))
  if (!nrow(moves)) return(df)
  stuck <- moves[is.na(moves$new_id), ]
  if (nrow(stuck)) {
    warning(sprintf("Game %s: no free id or clear place for late-entered id(s) %s; left as they are.",
                    game_id_val, paste(df$id[stuck$index], collapse = ", ")), call. = FALSE)
  }
  moves <- moves[!is.na(moves$new_id), ]
  if (!nrow(moves)) return(df)
  message(sprintf(
    "Game %s: moved %d play(s) entered after their quarter beside the play they belong to: %s",
    game_id_val, nrow(moves),
    paste(sprintf("%s %s -> %d (%s)", df$type[moves$index], df$id[moves$index],
                  moves$new_id, moves$quarter_time), collapse = ", ")
  ))
  moved_parent <- match(as.integer(df$parent_action_id), as.integer(df$id[moves$index]))
  relink <- which(!is.na(moved_parent))
  df$parent_action_id[relink] <- moves$new_id[moved_parent[relink]]
  df$id[moves$index] <- moves$new_id
  df$quarter_time[moves$index] <- moves$quarter_time
  df
}

apply_known_period_label_corrections <- function(df, game_id_val) {
  corr <- KNOWN_PERIOD_LABEL_CORRECTIONS |>
    dplyr::filter(game_id == as.integer(game_id_val))
  if (!nrow(corr)) return(df)

  for (i in seq_len(nrow(corr))) {
    target <-
      as.integer(df$id) >= corr$min_id[[i]] &
      as.integer(df$id) <= corr$max_id[[i]] &
      as.integer(df$quarter) == corr$wrong_quarter[[i]]

    df$quarter[target] <- corr$corrected_quarter[[i]]
    if ("parameters_current_quarter" %in% names(df)) {
      current_target <- target &
        !is.na(df$parameters_current_quarter) &
        as.integer(df$parameters_current_quarter) == corr$wrong_quarter[[i]]
      df$parameters_current_quarter[current_target] <- corr$corrected_quarter[[i]]
    }
    if ("parameters_quarter" %in% names(df)) {
      parameter_target <- target &
        !is.na(df$parameters_quarter) &
        as.integer(df$parameters_quarter) == corr$wrong_quarter[[i]]
      df$parameters_quarter[parameter_target] <- corr$corrected_quarter[[i]]
    }
  }

  df
}

#' Apply KNOWN_CLOCK_STAMP_CORRECTIONS to one game's raw action rows.
#'
#' Only touches `quarter_time`, and only where the feed still shows the
#' expected wrong value -- if the provider corrects its own feed for one of
#' these ids, the row is left untouched and a warning is raised instead of
#' silently overwriting already-correct data.
apply_known_clock_corrections <- function(df, game_id_val) {
  corr <- KNOWN_CLOCK_STAMP_CORRECTIONS |>
    dplyr::filter(game_id == as.integer(game_id_val)) |>
    dplyr::select(id, wrong_quarter_time, corrected_quarter_time)
  if (!nrow(corr)) return(df)

  df <- df |>
    dplyr::mutate(.join_id = as.integer(id)) |>
    dplyr::left_join(corr, by = c(".join_id" = "id"))

  mismatched <- df |>
    dplyr::filter(!is.na(corrected_quarter_time), quarter_time != wrong_quarter_time)
  if (nrow(mismatched)) {
    warning(
      sprintf(
        "Known clock correction for game %s skipped at id(s) %s: feed no longer shows the expected stamp. Re-verify KNOWN_CLOCK_STAMP_CORRECTIONS.",
        game_id_val, paste(unique(mismatched$id), collapse = ", ")
      ),
      call. = FALSE
    )
  }

  df |>
    dplyr::mutate(
      quarter_time = dplyr::if_else(
        !is.na(corrected_quarter_time) & quarter_time == wrong_quarter_time,
        corrected_quarter_time,
        quarter_time
      )
    ) |>
    dplyr::select(-.join_id, -wrong_quarter_time, -corrected_quarter_time)
}

# Game 406's provider Q4 contains a complete Q3 followed by the real Q4, but
# every real-Q4 action is stamped 00:00 (one rebound is 00:01). The provider's
# clock rows stop before Q4 and its box-score minutes inherit the same defect,
# so no exact game clock exists in either source. Preserve action order and
# approximate the real Q4 monotonically from wall-entry time instead:
#
#   4060592 at 16:16:09 -> 10:00 (opening reset begins)
#   4060747 at 16:41:32 -> 00:00 (last live action)
#
# The entire opening OUT/IN reset (4060592-4060611) is held at 10:00. This is
# deliberately game-specific and guarded by the observed broken clock shape;
# if the provider repairs any target row above 00:01, do not overwrite it.
apply_known_game406_wall_clock_correction <- function(df, game_id_val) {
  if (as.integer(game_id_val) != 406L) return(df)

  ids <- as.integer(df$id)
  target <- ids >= 4060592L & ids <= 4060749L & as.integer(df$quarter) == 4L
  if (!any(target)) return(df)

  parse_clock <- function(x) {
    parts <- strsplit(as.character(x), ":", fixed = TRUE)
    vapply(parts, function(p) {
      if (length(p) != 2L) return(NA_real_)
      suppressWarnings(as.numeric(p[[1]]) * 60 + as.numeric(p[[2]]))
    }, numeric(1))
  }
  observed_clock <- parse_clock(df$quarter_time[target])
  if (any(is.na(observed_clock)) || any(observed_clock > 1)) {
    warning(
      paste(
        "Game 406 wall-clock correction skipped: the provider no longer",
        "shows the expected 00:00/00:01 frozen Q4 stamps. Re-verify the fix."
      ),
      call. = FALSE
    )
    return(df)
  }

  parse_wall <- function(x) {
    parts <- strsplit(as.character(x), ":", fixed = TRUE)
    vapply(parts, function(p) {
      if (length(p) != 3L) return(NA_real_)
      suppressWarnings(
        as.numeric(p[[1]]) * 3600 + as.numeric(p[[2]]) * 60 + as.numeric(p[[3]])
      )
    }, numeric(1))
  }
  start_wall <- parse_wall(df$user_time[ids == 4060592L])[1]
  end_wall <- parse_wall(df$user_time[ids == 4060747L])[1]
  target_wall <- parse_wall(df$user_time[target])
  target_order <- order(ids[target], target_wall)
  if (
    is.na(start_wall) || is.na(end_wall) || end_wall <= start_wall ||
    any(is.na(target_wall)) || any(diff(target_wall[target_order]) < 0)
  ) {
    warning(
      "Game 406 wall-clock correction skipped: missing or non-monotone wall-time anchors.",
      call. = FALSE
    )
    return(df)
  }

  corrected_seconds <- round(
    600 * (end_wall - target_wall) / (end_wall - start_wall)
  )
  corrected_seconds <- pmax(0, pmin(600, corrected_seconds))
  target_ids <- ids[target]
  corrected_seconds[target_ids <= 4060611L] <- 600
  corrected_seconds[target_ids >= 4060747L] <- 0

  # The provider records one dead-ball substitution as adjacent OUT and IN
  # actions, often one or two wall seconds apart. Keep every uninterrupted
  # substitution block on one synthetic game-clock second so interpolation
  # cannot manufacture a transient four- or six-player interval.
  if ("type" %in% names(df)) {
    target_indices <- which(target)
    ordered_indices <- target_indices[target_order]
    ordered_is_sub <- as.character(df$type[ordered_indices]) == "substitution"
    run_start <- ordered_is_sub & !c(FALSE, head(ordered_is_sub, -1L))
    run_id <- cumsum(run_start)
    for (run in unique(run_id[ordered_is_sub])) {
      ordered_positions <- which(ordered_is_sub & run_id == run)
      target_positions <- match(ordered_indices[ordered_positions], target_indices)
      corrected_seconds[target_positions] <- corrected_seconds[target_positions[[1]]]
    }
  }

  corrected_clock <- sprintf(
    "%02d:%02d",
    corrected_seconds %/% 60,
    corrected_seconds %% 60
  )

  df$quarter_time[target] <- corrected_clock
  df
}

# A run of dead-ball events (substitutions, timeouts) stamped with a clock
# later in the period than the plays that follow it: after the run the clock
# jumps back more than CLOCK_RUN_JUMP_SECONDS, and the run is shorter than the
# stretch of plays it overtakes. The canonical clock is a running maximum, so
# such a run hands its time to every play after it until the clock catches up
# (games 398, 399, 459 Q3; 62506 Q3: zero-point stints, minutes on the wrong
# players). A dead-ball event happens at the clock it interrupts, so the run
# takes the clock of the last event before it in the period, or the period's
# start. Runs holding a live play are left to KNOWN_CLOCK_STAMP_CORRECTIONS
# (by hand), and a live play stamped EARLIER than its neighbours is left alone:
# the running maximum already ignores it (a dead-ball event stamped earlier:
# early_stamped_dead_ball_events() below). Scan of every game 2024-25 to
# 2026-27 (2026-11-21): the rule fires on 459 Q3 (the 20 hand-listed rows,
# same result) and 62506 Q3 (2 substitutions in a 5:07 timeout stamped 4:21).
CLOCK_RUN_JUMP_SECONDS <- 24
CLOCK_RUN_DEAD_BALL_TYPES <- c("substitution", "timeout")

#' Misplaced dead-ball runs in one game's rows, given in id order.
#'
#' @param quarter,remaining,type one entry per row; `remaining` is seconds
#'   left in the period.
#' @return data.frame(index, remaining): the rows to restamp and their clock.
misplaced_dead_ball_runs <- function(quarter, remaining, type,
                                     jump = CLOCK_RUN_JUMP_SECONDS,
                                     dead_ball = CLOCK_RUN_DEAD_BALL_TYPES) {
  out_index <- integer(0)
  out_remaining <- numeric(0)
  for (q in unique(quarter[!is.na(quarter)])) {
    rows <- which(quarter == q)
    r <- remaining[rows]
    n <- length(r)
    if (n < 2) next
    period_start <- if (q <= 4) 600 else 300
    for (k in 2:n) {
      if (is.na(r[k]) || is.na(r[k - 1]) || r[k] <= r[k - 1] + jump) next
      # The run: rows before k stamped later in the period than row k.
      j <- k - 1
      while (j >= 1 && !is.na(r[j]) && r[j] < r[k] - jump) j <- j - 1
      run <- seq.int(j + 1, k - 1)
      # The plays it overtakes: rows from k until the clock catches up.
      after <- 0L
      while (k + after <= n && !is.na(r[k + after]) && r[k + after] > max(r[run]) + jump) {
        after <- after + 1L
      }
      if (!all(type[rows[run]] %in% dead_ball) || length(run) >= after) next
      anchor <- if (j >= 1) r[j] else period_start
      out_index <- c(out_index, rows[run])
      out_remaining <- c(out_remaining, rep(anchor, length(run)))
    }
  }
  data.frame(index = out_index, remaining = out_remaining)
}

# The opposite slip: a dead-ball event entered after a play but stamped EARLIER
# in the period than it, usually with the period-start clock (463 Q4: a
# substitution after the 09:55 turnover stamped 10:00; 474 Q2: one after the
# 09:58 foul and its free throws). Lineups are keyed on the clock, so such an
# event joins the lineup of the clock it carries, and the plays between that
# clock and its id have no lineup: the coverage gate rolls the game back.
# Taken in id order, the event happened in the dead ball it was entered in, so
# it takes the clock of the row before it -- but only when that clock is
# plausible, i.e. the next play is not stamped earlier in the period than it.

#' Dead-ball events stamped earlier in the period than the row before them.
#'
#' @param quarter,remaining,type one entry per row, in id order; `remaining`
#'   is seconds left in the period.
#' @return data.frame(index, remaining): the rows to restamp and their clock.
early_stamped_dead_ball_events <- function(quarter, remaining, type,
                                           dead_ball = CLOCK_RUN_DEAD_BALL_TYPES) {
  out_index <- integer(0)
  out_remaining <- numeric(0)
  for (q in unique(quarter[!is.na(quarter)])) {
    rows <- which(quarter == q & !is.na(remaining))
    r <- remaining[rows]
    live <- !(type[rows] %in% dead_ball)
    for (k in seq_along(rows)[-1]) {
      if (live[k] || r[k] <= r[k - 1]) next
      nxt <- which(live & seq_along(rows) > k)[1]
      if (is.na(nxt) || r[nxt] > r[k - 1]) next
      r[k] <- r[k - 1]
      out_index <- c(out_index, rows[k])
      out_remaining <- c(out_remaining, r[k])
    }
  }
  data.frame(index = out_index, remaining = out_remaining)
}

#' Restamp misplaced dead-ball runs (misplaced_dead_ball_runs()), then
#' early-stamped dead-ball events (early_stamped_dead_ball_events()), in one
#' game's raw action rows. Only `quarter_time` changes; clock rows are
#' ignored, as clean_actions() drops them.
restamp_misplaced_dead_ball_runs <- function(df, game_id_val) {
  if (!nrow(df)) return(df)
  ord <- order(suppressWarnings(as.integer(df$id)), df$source_row)
  ord <- ord[df$type[ord] != "clock"]
  quarter <- as.integer(df$quarter[ord])
  remaining <- suppressWarnings(
    lubridate::period_to_seconds(lubridate::ms(df$quarter_time[ord]))
  )
  runs <- misplaced_dead_ball_runs(quarter, remaining, df$type[ord])
  remaining[runs$index] <- runs$remaining
  early <- early_stamped_dead_ball_events(quarter, remaining, df$type[ord])
  fixes <- rbind(runs, early)
  if (!nrow(fixes)) return(df)
  target <- ord[fixes$index]
  corrected <- sprintf("%02d:%02d", as.integer(fixes$remaining %/% 60), as.integer(fixes$remaining %% 60))
  message(sprintf(
    "Game %s: restamped %d dead-ball event(s) whose clock is out of id order: %s",
    game_id_val, length(target),
    paste(sprintf("%s %s->%s", df$id[target], df$quarter_time[target], corrected), collapse = ", ")
  ))
  df$quarter_time[target] <- corrected
  df
}

clean_actions <- function(pbp) {
  a <- tibble::as_tibble(pbp$result$actions) |>
    dplyr::mutate(source_row = dplyr::row_number()) |>
    tidyr::unnest(parameters, names_sep = "_") |>
    janitor::clean_names()

  game_id_val <- pbp$result$gameInfo$gameId

  # Correct known period-label errors before deriving game time or lineups.
  a <- apply_known_period_label_corrections(a, game_id_val)
  # Then the general rules for plays whose quarter goes backwards in id order.
  a <- relabel_mislabelled_quarters(a, game_id_val)
  a <- move_late_entered_plays(a, game_id_val)

  # Correct known bad clock stamps BEFORE end_quarter_seconds_remaining /
  # end_game_seconds_remaining are derived from quarter_time below, so the
  # displayed clock and the clock used downstream never disagree.
  a <- apply_known_clock_corrections(a, game_id_val)
  a <- apply_known_game406_wall_clock_correction(a, game_id_val)
  # Then the general rules for dead-ball events whose clock is out of id order.
  a <- restamp_misplaced_dead_ball_runs(a, game_id_val)

  out <- a |>
    filter(type != "clock") |>
    mutate(
      game_id = as.integer(game_id_val),
      end_quarter_seconds_remaining = lubridate::period_to_seconds(lubridate::ms(quarter_time)),
      end_game_seconds_remaining = dplyr::if_else(
        quarter < 5,
        end_quarter_seconds_remaining + (4 - quarter) * 600,
        as.numeric(end_quarter_seconds_remaining)
      ),
      parameters_points = dplyr::if_else(
        parameters_made == "made" & type == "freeThrow", 1L,
        dplyr::coalesce(parameters_points, NA_integer_)
      ),
      team_score = dplyr::if_else(parameters_made %in% "made", dplyr::coalesce(parameters_points, 0L), 0L),
      id = as.integer(id),
      parent_action_id = dplyr::if_else(parent_action_id == 0L, id, parent_action_id),
      team_id = as.integer(team_id),
      player_id = as.integer(player_id),
      end_game_seconds_remaining = as.numeric(end_game_seconds_remaining)
    ) %>%
    # Known source edit in game 381: an earlier Q2 00:00 boundary block was
    # repeated with shifted IDs. Drop only the earlier block; keep later rows.
    dplyr::filter(
      !(
        game_id == 381L &
          id >= 3810375L & id <= 3810385L &
          quarter == 2L &
          quarter_time == "00:00" &
          user_time %in% c("18:37:30", "18:37:33", "18:37:34", "18:37:37")
      ),
      !(
        game_id == 406L &
          id %in% c(4060238L, 4060239L) &
          type == "quarter"
      )
    ) %>%
    dplyr::arrange(game_id, team_id, id, user_time, source_row) %>%
    dplyr::group_by(game_id, team_id, id) %>%
    dplyr::slice_head(n = 1) %>%
    dplyr::ungroup() %>%
    dplyr::select(-source_row)

  duplicate_action_ids <- out %>%
    dplyr::count(game_id, id, name = "n") %>%
    dplyr::filter(n > 1)
  if (nrow(duplicate_action_ids)) {
    examples <- paste(
      utils::head(
        sprintf("%s/%s x%s", duplicate_action_ids$game_id, duplicate_action_ids$id, duplicate_action_ids$n),
        10
      ),
      collapse = ", "
    )
    stop(
      sprintf(
        "Duplicate PBP action IDs remain after known fixes. Review source rows before choosing a collapse rule: %s",
        examples
      ),
      call. = FALSE
    )
  }

  out
}




extract_roster <- function(pbp) {
  gi <- pbp$result$gameInfo
  if (is.null(gi)) return(tibble::tibble())

  normalize_side <- function(team) {
    if (is.null(team) || is.null(team$players) || !length(team$players)) {
      return(tibble::tibble())
    }
    tibble::as_tibble(team$players) |>
      mutate(
        team_id = team$id,
        game_id = gi$gameId,
        team_name = team$name,
        team_name_local = team$nameLocal
      )
  }

  roster <- dplyr::bind_rows(
    normalize_side(gi$awayTeam),
    normalize_side(gi$homeTeam)
  )
  if (!nrow(roster)) return(tibble::tibble())

  roster |>
    rename(player_id = id) |>
    mutate(across(c(game_id, team_id, player_id), as.integer)) |>
    distinct(game_id, team_id, player_id, .keep_all = TRUE)
}

extract_starters <- function(box) {
  bs <- box$result$boxscore
  gi <- bs$gameInfo
  if (is.null(bs$homeTeam) || is.null(bs$awayTeam)) return(tibble::tibble())

  normalize_side <- function(players_tbl, team_id, game_id) {
    side <- tibble::as_tibble(players_tbl)
    if (!nrow(side)) {
      return(tibble::tibble(
        game_id = integer(0),
        team_id = integer(0),
        player_id = integer(0),
        starter = logical(0)
      ))
    }
    if (!"player_id" %in% names(side) && "playerId" %in% names(side)) {
      side <- dplyr::rename(side, player_id = playerId)
    }
    if (!"player_id" %in% names(side) && "id" %in% names(side)) {
      side <- dplyr::rename(side, player_id = id)
    }
    if (!"player_id" %in% names(side)) {
      return(tibble::tibble(
        game_id = integer(0),
        team_id = integer(0),
        player_id = integer(0),
        starter = logical(0)
      ))
    }
    side |>
      dplyr::mutate(
        team_id = as.integer(team_id),
        game_id = as.integer(game_id),
        player_id = suppressWarnings(as.integer(player_id))
      )
  }

  home <- normalize_side(bs$homeTeam$players, gi$homeTeamId, gi$gameId)
  away <- normalize_side(bs$awayTeam$players, gi$awayTeamId, gi$gameId)

  out <- dplyr::bind_rows(away, home)
  if (!"starter" %in% names(out) && "isStarter" %in% names(out)) out$starter <- out$isStarter
  if (!"starter" %in% names(out) && "starterSign" %in% names(out)) out$starter <- out$starterSign
  if (!"starter" %in% names(out)) out$starter <- FALSE

  out |>
    mutate(
      across(c(game_id, team_id, player_id), as.integer),
      starter = dplyr::coalesce(as.logical(starter), FALSE)
    ) |>
    distinct(game_id, team_id, player_id, .keep_all = TRUE) |>
    dplyr::select(game_id, team_id, player_id, starter)
}

roster_squish_text <- function(x) {
  out <- trimws(gsub("\\s+", " ", as.character(x)))
  out[!is.na(out) & out == ""] <- NA_character_
  out
}

normalize_full_roster_fields <- function(roster_df) {
  if (is.null(roster_df) || !nrow(roster_df)) return(roster_df)

  text_cols <- intersect(
    c(
      "firstname", "lastname",
      "firstnamelocal", "lastnamelocal",
      "team_name", "team_name_local", "team_name_sched"
    ),
    names(roster_df)
  )
  for (col in text_cols) {
    roster_df[[col]] <- roster_squish_text(roster_df[[col]])
  }

  if (all(c("team_name", "team_name_sched") %in% names(roster_df))) {
    roster_df$team_name <- dplyr::coalesce(roster_df$team_name_sched, roster_df$team_name)
  }
  if ("lastname" %in% names(roster_df)) {
    roster_df$lastname <- gsub("\\.\\s+", ".", roster_df$lastname)
  }

  if (all(c("player_id", "firstname", "lastname") %in% names(roster_df))) {
    is_goldman <- roster_df$player_id == 29543L &
      roster_df$firstname %in% c("\u05d9\u05e8\u05d5\u05df", "×™×¨×•×Ÿ")
    roster_df$firstname[is_goldman] <- "YARON"
    roster_df$lastname[is_goldman] <- "GOLDMAN"
  }

  if (all(c("game_year", "team_id", "player_id", "firstname", "lastname") %in% names(roster_df))) {
    is_justin_edler_davis <- roster_df$game_year == 2026L &
      roster_df$team_id == 6L &
      roster_df$player_id == 2114L
    roster_df$firstname[is_justin_edler_davis] <- "JUSTIN EDLER"
    roster_df$lastname[is_justin_edler_davis] <- "DAVIS"
  }

  roster_df
}

# Keep existing roster identity fields when source payload lacks them.
enrich_roster_names_from_existing <- function(pg, schema, roster_df) {
  if (!nrow(roster_df)) return(roster_df)

  keep_cols <- c(
    "game_id", "team_id", "player_id",
    "team_name", "team_name_local",
    "firstname", "lastname",
    "firstnamelocal", "lastnamelocal"
  )

  existing <- tbl(pg, dbplyr::in_schema(schema, "full_rosters")) |>
    dplyr::filter(game_id %in% !!unique(roster_df$game_id)) |>
    dplyr::select(dplyr::any_of(keep_cols)) |>
    dplyr::collect() |>
    dplyr::distinct(game_id, team_id, player_id, .keep_all = TRUE)

  out <- roster_df |>
    dplyr::left_join(
      existing,
      by = c("game_id", "team_id", "player_id"),
      suffix = c("", "_old")
    )

  for (nm in setdiff(keep_cols, c("game_id", "team_id", "player_id"))) {
    old_nm <- paste0(nm, "_old")
    if (nm %in% names(out) && old_nm %in% names(out)) {
      out[[nm]] <- dplyr::coalesce(out[[nm]], out[[old_nm]])
      out[[old_nm]] <- NULL
    }
  }

  out
}

complete_roster_from_action_players <- function(pg, schema, roster_df, actions_df, log_msg = message) {
  if (is.null(actions_df) || !nrow(actions_df)) return(roster_df)
  if (!all(c("game_id", "game_year", "team_id", "player_id") %in% names(actions_df))) return(roster_df)
  if (is.null(roster_df) || !nrow(roster_df)) roster_df <- tibble::tibble()

  collapse_value <- if (exists("first_present_value", mode = "function")) {
    first_present_value
  } else {
    function(x) {
      if (is.logical(x)) return(any(x, na.rm = TRUE))
      if (is.numeric(x) || is.integer(x)) {
        x <- x[!is.na(x)]
        return(if (length(x)) x[[1]] else NA)
      }
      x_chr <- as.character(x)
      x_chr <- x_chr[!is.na(x_chr) & nzchar(trimws(x_chr))]
      if (length(x_chr)) x_chr[[1]] else NA_character_
    }
  }

  action_players <- actions_df |>
    dplyr::filter(!is.na(team_id), team_id != 0L, !is.na(player_id), player_id != 0L) |>
    dplyr::distinct(game_id, game_year, team_id, player_id)

  if (!nrow(action_players)) return(roster_df)

  roster_keys <- if (nrow(roster_df) && all(c("game_id", "team_id", "player_id") %in% names(roster_df))) {
    roster_df |> dplyr::distinct(game_id, team_id, player_id)
  } else {
    tibble::tibble(game_id = integer(), team_id = integer(), player_id = integer())
  }

  missing_players <- dplyr::anti_join(
    action_players,
    roster_keys,
    by = c("game_id", "team_id", "player_id")
  )
  if (!nrow(missing_players)) return(roster_df)

  roster_cols <- unique(c(
    names(roster_df),
    "player_id", "apiid", "firstname", "lastname", "firstnamelocal", "lastnamelocal",
    "inroster", "jerseynumber", "team_id", "game_id", "team_name", "team_name_local",
    "is_on", "game_year"
  ))

  existing <- tbl(pg, dbplyr::in_schema(schema, "full_rosters")) |>
    dplyr::filter(
      game_year %in% !!unique(missing_players$game_year),
      team_id %in% !!unique(missing_players$team_id),
      player_id %in% !!unique(missing_players$player_id)
    ) |>
    dplyr::select(dplyr::any_of(setdiff(roster_cols, "game_id"))) |>
    dplyr::collect()

  if (!nrow(existing)) {
    log_msg(sprintf(
      "  roster recovery: no existing names found for %d action player(s)",
      nrow(missing_players)
    ), "WARN")
    return(roster_df)
  }

  existing <- existing |>
    dplyr::group_by(game_year, team_id, player_id) |>
    dplyr::summarise(
      dplyr::across(
        dplyr::all_of(setdiff(names(existing), c("game_year", "team_id", "player_id"))),
        collapse_value
      ),
      .groups = "drop"
    )

  recovered <- missing_players |>
    dplyr::left_join(existing, by = c("game_year", "team_id", "player_id")) |>
    dplyr::filter(!is.na(firstname) | !is.na(lastname))

  if (!nrow(recovered)) {
    log_msg(sprintf(
      "  roster recovery: existing rows lacked names for %d action player(s)",
      nrow(missing_players)
    ), "WARN")
    return(roster_df)
  }

  for (nm in setdiff(roster_cols, names(roster_df))) roster_df[[nm]] <- NA
  for (nm in setdiff(roster_cols, names(recovered))) recovered[[nm]] <- NA

  out <- dplyr::bind_rows(
    roster_df[, roster_cols, drop = FALSE],
    recovered[, roster_cols, drop = FALSE]
  ) |>
    dplyr::distinct(game_id, team_id, player_id, .keep_all = TRUE)

  log_msg(sprintf(
    "  roster recovery: added %d missing action player row(s) from existing season rosters",
    nrow(recovered)
  ))
  out
}

action_player_roster_gaps <- function(actions_df, roster_df) {
  required_action_cols <- c("game_id", "team_id", "player_id", "type")
  required_roster_cols <- c("game_id", "team_id", "player_id")
  if (!all(required_action_cols %in% names(actions_df))) {
    stop("actions_df is missing action-player roster guard columns", call. = FALSE)
  }
  if (!all(required_roster_cols %in% names(roster_df))) {
    stop("roster_df is missing action-player roster guard columns", call. = FALSE)
  }

  action_players <- actions_df |>
    dplyr::filter(
      !is.na(game_id),
      !is.na(team_id),
      team_id != 0L,
      !is.na(player_id),
      player_id != 0L
    ) |>
    dplyr::group_by(game_id, team_id, player_id) |>
    dplyr::summarise(
      action_rows = dplyr::n(),
      action_types = paste(sort(unique(type)), collapse = ","),
      .groups = "drop"
    )

  roster_keys <- roster_df |>
    dplyr::filter(
      !is.na(game_id),
      !is.na(team_id),
      !is.na(player_id)
    ) |>
    dplyr::distinct(game_id, team_id, player_id)

  dplyr::anti_join(
    action_players,
    roster_keys,
    by = c("game_id", "team_id", "player_id")
  ) |>
    dplyr::arrange(game_id, team_id, player_id)
}

assert_action_players_in_roster <- function(actions_df, roster_df, log_msg = message) {
  gaps <- action_player_roster_gaps(actions_df, roster_df)
  if (nrow(gaps)) {
    examples <- utils::head(sprintf(
      "game=%s team=%s player=%s actions=%s types=%s",
      gaps$game_id,
      gaps$team_id,
      gaps$player_id,
      gaps$action_rows,
      gaps$action_types
    ), 10L)
    stop(sprintf(
      paste0(
        "Action-player roster guard failed for %d context(s): %s. ",
        "Recover or correct the roster before publishing this game."
      ),
      nrow(gaps),
      paste(examples, collapse = "; ")
    ), call. = FALSE)
  }

  log_msg("  action-player roster guard passed")
  invisible(TRUE)
}

ensure_pws_num_starters_cols <- function(pg, schema = SCHEMA) {
  DBI::dbExecute(pg, sprintf(
    'ALTER TABLE "%s"."pws" ADD COLUMN IF NOT EXISTS num_starters_offense integer;',
    schema
  ))
  DBI::dbExecute(pg, sprintf(
    'ALTER TABLE "%s"."pws" ADD COLUMN IF NOT EXISTS num_starters_defense integer;',
    schema
  ))
}

# =========================
# Core computations (no transmute)
# =========================
compute_lineups_lookup <- function(pg) {
  actions <- tbl(pg, in_schema(SCHEMA, "actions_clean")) |> filter(game_id %in% sched_subset$game_id)
  subs <- actions |> filter(type == "substitution") |>    mutate(parameters_player_in = if_else(!is.na(parameters_player_in), player_id, NA), 
                                                                 parameters_player_out = if_else(!is.na(parameters_player_out), player_id, NA))
  full_rosters <- tbl(pg, dbplyr::in_schema(SCHEMA, "full_rosters"))
  # Period-opening anchors (etl/period_opening_anchors.R): one payload-free row
  # per team at each period's first action from Q2 on, so a team that does not
  # substitute at a boundary still gets a lineup state there. period_anchor
  # marks them for apply_period_anchor_gates(); it is not a table column.
  anchors <- period_opening_anchors_tbl(
    actions,
    full_rosters |> filter(game_id %in% sched_subset$game_id) |> distinct(game_id, team_id)
  )
  subs <- union_all(
    subs |> mutate(period_anchor = FALSE),
    anchors |> mutate(period_anchor = TRUE)
  )
  
  
  full_rosters |>
    distinct(player_id, game_id, team_id, game_year, starter) |>
    inner_join(subs, by = c("team_id", "game_id")) |>
    mutate(
      is_on = case_when(
        player_id.x == parameters_player_in  ~ 1,
        player_id.x == parameters_player_out ~ 0,
        TRUE ~ NA_real_
      )
    ) |>
    group_by(game_id, player_id.x) |>
    dbplyr::window_order(id, quarter, desc(end_game_seconds_remaining), user_time) |>
    fill(is_on, .direction = "down") |>
    mutate(.ord = row_number()) |>
    ungroup() |>
    slice_max(
      order_by = .ord, n = 1, with_ties = FALSE,
      by = c(game_id, quarter, quarter_time, end_game_seconds_remaining,
             player_id.x, team_id)
    ) |>
    rename(player_id = player_id.x) |>
    mutate(
      is_on_verdict = is_on) |>
    
    mutate(
      lineup_id = dbplyr::sql("
    string_agg(
      CASE WHEN is_on_verdict = 1 THEN player_id::text END,
      '_'
    ) OVER (
      PARTITION BY game_id, team_id, quarter, end_game_seconds_remaining
      ORDER BY player_id::bigint
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
  "),
      n_on = dbplyr::sql("
    sum(CASE WHEN is_on_verdict = 1 THEN 1 ELSE 0 END)
    OVER (
      PARTITION BY game_id, team_id, quarter, id
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
  ")
    ) |>
    mutate(
      lineup_hash = dbplyr::sql("md5(lineup_id)"),
      num_starters = dbplyr::sql("
    sum(
      CASE
        WHEN is_on_verdict = 1 AND COALESCE(starter, FALSE) THEN 1
        ELSE 0
      END
    ) OVER (
      PARTITION BY game_id, team_id, quarter, id
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
  ")
    )
}


compute_stints <- function(pg) {
  poss <- tbl(pg, in_schema(SCHEMA, "possessions"))
  ll   <- tbl(pg, in_schema(SCHEMA, "lineups_lookup"))
  
  lineups_segments <- ll |>
    distinct(id, game_id, team_id, quarter, quarter_time,
             end_game_seconds_remaining, lineup_id, lineup_hash) |>
    group_by(game_id, team_id) |>
    dbplyr::window_order(quarter, id) |>
    #arrange(quarter, desc(end_game_seconds_remaining), id) |>
    left_join(
      poss |>
        select(id, game_id, quarter) |>
        group_by(quarter, game_id) |>
        summarise(last_id = max(id), .groups = "drop") |>
        filter(quarter >= 4) |>
        ungroup(),
      by = c("game_id", "quarter") 
    ) |>
    mutate(
      start_segment = end_game_seconds_remaining,
      end_segment   = case_when(lead(quarter) > quarter & lead(quarter) >= 5 ~ 0,
                                TRUE ~ coalesce(lead(end_game_seconds_remaining), 0)),
      start_id = id,
      end_id   = coalesce(lead(id), last_id)
    ) |>
    ungroup() |>
    select(-last_id)
  
  stints_stage <- lineups_segments |>
    ungroup() |>
    dbplyr::window_order(quarter, desc(start_segment)) |>
    #arrange(quarter, desc(start_segment)) |>
    inner_join(lineups_segments, by = c("game_id"), suffix = c("_offense","_defense")) |>
    filter(team_id_offense != team_id_defense,
           quarter_offense == quarter_defense) |>
    mutate(
      final_start_seg = pmin(start_segment_offense, start_segment_defense),
      final_end_seg   = pmax(end_segment_offense, end_segment_defense),
      final_start_id  = pmax(start_id_offense, start_id_defense),
      final_end_id    = pmin(end_id_offense, end_id_defense),
      quarter_min     = pmin(quarter_offense, quarter_defense),
      q_bucket        = as.integer(quarter_min)
    ) |>
    filter(final_end_id > final_start_id) |>
    group_by(game_id, final_start_id, final_end_id) |>
    mutate(segment_id = dbplyr::sql("
      DENSE_RANK() OVER (PARTITION BY game_id ORDER BY final_start_id, final_end_id)
    ")) |>
    ungroup()
}

add_terminal_stint_join_end <- function(stints_df) {
  stints_df |>
    dplyr::group_by(game_id, team_id, q_bucket) |>
    dplyr::mutate(
      # Persisted final_end_id remains a real action FK. Only the final
      # half-open join boundary advances by one so the maximum action ID is
      # attributable without overlapping adjacent stints.
      .join_end_id = dplyr::if_else(
        final_end_id == max(final_end_id),
        final_end_id + 1L,
        final_end_id
      )
    ) |>
    dplyr::ungroup()
}

# =========================
# Orchestrator
# =========================
etl_update <- function() {
  # schedule (with optional season / competition)
  sched_df <- fetch_israel_schedule() %>%
    filter(score_team1 > 0)
  
  upsert_by_like(pg, SCHEMA, "schedule", sched_subset)
  
  # which games to process
  if (is.null(game_ids)) {
    existing <- dbGetQuery(pg, sprintf('SELECT DISTINCT game_id FROM "%s"."actions_clean"', SCHEMA))
    ids <- setdiff(sched_df$game_id, existing$game_id) |> sort() |> unique()
  } else {
    ids <- sort(unique(as.integer(game_id)))
  }
  if (!length(ids)) { message("Nothing to do."); return(invisible()) }
  ensure_pws_num_starters_cols(pg, SCHEMA)
  
  DBI::dbExecute(pg, "BEGIN;")
  on.exit(try(DBI::dbExecute(pg, "ROLLBACK;"), silent = TRUE), add = TRUE)
  
  
  # fetch PBP JSON
  sched_subset <- dplyr::semi_join(sched_df, tibble::tibble(game_id = ids), by = "game_id")
  pbps <- purrr::map2(sched_subset$game_id, sched_subset$pbp_url, fetch_game_pbp)
  
  pbps <- purrr::map2(new_games$game_id, new_games$pbp_link, fetch_game_pbp)
  
  # actions_clean
  actions_df <- purrr::map(pbps, clean_actions) |> list_rbind()
  
  
  upsert_by_like(pg, SCHEMA, "actions_clean", actions_df, manage_transaction = FALSE)
  
  
  # subs
  subs_df <- actions_df %>% filter(type == "substitution") |> 
    mutate(parameters_player_in = if_else(!is.na(parameters_player_in), player_id, NA), 
           parameters_player_out = if_else(!is.na(parameters_player_out), player_id, NA))
  upsert_by_like(pg, SCHEMA, "subs", subs_df, manage_transaction = FALSE)
  
  subs_df %>%
    select(parameters_player_in)
  # full_rosters (names from PBP, starter sign from box)
  boxes <- purrr::map2(sched_subset$game_id, sched_subset$box_url, fetch_game_box)
  game_year_map <- sched_subset |>
    dplyr::select(game_id, game_year) |>
    dplyr::distinct() |>
    dplyr::mutate(game_year = as.integer(game_year))
  roster_df <- purrr::map(pbps, extract_roster) |> list_rbind() |> rename_with(tolower) %>%
    dplyr::left_join(game_year_map, by = "game_id")
  starters_df <- purrr::map(boxes, extract_starters) |> list_rbind() |> rename_with(tolower)
  team_name_map <- sched_subset |>
    dplyr::transmute(
      game_id,
      team_id = as.integer(team1),
      team_name_sched = as.character(team_name_eng_1)
    ) |>
    dplyr::bind_rows(
      sched_subset |>
        dplyr::transmute(
          game_id,
          team_id = as.integer(team2),
          team_name_sched = as.character(team_name_eng_2)
        )
    )
  if (nrow(starters_df)) {
    roster_df <- roster_df |>
      dplyr::left_join(starters_df, by = c("game_id", "team_id", "player_id"))
  }
  if (!"starter" %in% names(roster_df)) roster_df$starter <- FALSE
  roster_df <- roster_df |>
    dplyr::left_join(team_name_map, by = c("game_id", "team_id")) |>
    dplyr::mutate(
      firstname = trimws(gsub("\\s+", " ", as.character(firstname))),
      lastname = trimws(gsub("\\s+", " ", as.character(lastname))),
      lastname = gsub("\\.\\s+", ".", lastname),
      team_name = dplyr::coalesce(team_name_sched, team_name),
      team_name = trimws(gsub("\\s+", " ", as.character(team_name))),
      firstname = dplyr::if_else(player_id == 29543L & firstname == "ירון", "YARON", firstname),
      lastname = dplyr::if_else(player_id == 29543L & lastname == "גולדמן", "GOLDMAN", lastname),
      starter = dplyr::coalesce(as.logical(starter), FALSE)
    ) |>
    normalize_full_roster_fields() |>
    dplyr::select(-team_name_sched)
  roster_df <- enrich_roster_names_from_existing(pg, SCHEMA, roster_df)
  
  upsert_by_like(pg, SCHEMA, "full_rosters", roster_df, manage_transaction = FALSE)
  
  # possessions
  actions_tbl <- tbl(pg, dbplyr::in_schema(SCHEMA, "actions_clean")) |> filter(game_id %in% sched_subset$game_id)
  poss_stage  <- compute_possessions(actions_tbl) |> collect() |> rename(quarter = quarter.x) |> 
    select(-quarter.y) 
  
  upsert_by_like(pg, SCHEMA, "possessions", poss_stage, manage_transaction = FALSE)
  
  # lineups_lookup
  df_lineups_df <- compute_lineups_lookup(pg) |> filter(game_id %in% sched_subset$game_id) |> collect()
  df_lineups_df <- apply_period_anchor_gates(
    df_lineups_df, actions_df, distinct(roster_df, game_id, team_id),
    log_msg = function(msg, level = "INFO") message(msg)
  )
  upsert_by_like(pg, SCHEMA, "lineups_lookup", df_lineups_df, manage_transaction = FALSE)
  lineup_starters <- df_lineups_df %>%
    dplyr::select(game_id, team_id, lineup_hash, num_starters) %>%
    dplyr::distinct(game_id, team_id, lineup_hash, .keep_all = TRUE)
  
  
  # stints
  stints_df <- compute_stints(pg) |> filter(game_id %in% sched_subset$game_id) |> collect() %>% 
    select(team_id_offense, game_id, final_start_seg, final_end_seg,
           segment_id, lineup_hash_offense, lineup_hash_defense, team_id_defense, q_bucket,
           final_start_id, final_end_id) %>%
    rename(team_id = team_id_offense)
  
  upsert_by_like(pg, SCHEMA, "stints", stints_df, manage_transaction = FALSE)
  
  stints_for_join <- add_terminal_stint_join_end(stints_df)
  by <- join_by(team_id, game_id, q_bucket, between(id, final_start_id, .join_end_id, bounds = "[)"))

  pws_stage <- left_join(poss_stage %>%
                           mutate(q_bucket = as.integer(quarter)), stints_for_join, by) %>%
    dplyr::select(-.join_end_id)
  pws_stage <- pws_stage %>%
    dplyr::left_join(
      lineup_starters %>%
        dplyr::rename(
          lineup_hash_offense = lineup_hash,
          num_starters_offense = num_starters
        ),
      by = c("game_id", "team_id", "lineup_hash_offense")
    ) %>%
    dplyr::left_join(
      lineup_starters %>%
        dplyr::rename(
          team_id_defense = team_id,
          lineup_hash_defense = lineup_hash,
          num_starters_defense = num_starters
        ),
      by = c("game_id", "team_id_defense", "lineup_hash_defense")
    )
  
  
  pws_stage <- assert_gameplay_lineup_coverage(
    actions_df, pws_stage, df_lineups_df,
    log_msg = function(msg, level = "ERROR") message(msg),
    diagnostic_dir = ETL_RUN_FILES_DIR
  )
  upsert_by_like(pg, SCHEMA, "pws", pws_stage, manage_transaction = FALSE)

  DBI::dbExecute(pg, "ANALYZE;")
  DBI::dbExecute(pg, "COMMIT;")
  on.exit(NULL, add = FALSE)
  record_lineup_coverage_dropped(attr(pws_stage, "lineup_coverage_dropped"),
                                 ETL_RUN_FILES_DIR)
  message(sprintf("✅ %s ETL done for games: %s", toupper(APP_ENV), paste(ids, collapse = ", ")))
}

# =========================
# Usage
# =========================
Sys.setenv(APP_ENV = "test"); etl_update()
# Sys.setenv(APP_ENV = "prod"); etl_update()
#etl_update(c(62436), season = "2024/25", competition = "Israeli League")
