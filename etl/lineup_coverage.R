# Israeli gameplay coverage gate. Run after any lineup recovery and before
# committing pws. Boundary/reset rows can be incomplete; gameplay cannot.
LINEUP_COVERAGE_GAMEPLAY_TYPES <- c(
  "shot", "freeThrow", "rebound", "assist", "steal", "block",
  "turnover", "foul", "foul-drawn", "deflection", "jumpBall"
)

# Two severities (2026-11-10, game 462: one stray foul-drawn rolled back a
# whole game). A game still fails on any shot, free throw, turnover, rebound,
# assist or foul (points, possessions, or a free-throw trip's credit lineup
# hang off these), on any duplicate or period/type drift (a pipeline fault),
# and on more than LINEUP_COVERAGE_MAX_TOLERATED failures (a structural fault
# such as game 417's mislabelled period). Otherwise a failing action that
# carries no points or possession is left out of pws, logged, and reported by
# the data-quality check AO_lineup_coverage_dropped_actions.
LINEUP_COVERAGE_TOLERATED_TYPES <- c("foul-drawn", "deflection", "steal", "block", "jumpBall")
LINEUP_COVERAGE_TOLERATED_REASONS <- c(
  "missing segment", "invalid opposing team",
  "invalid offense lineup", "invalid defense lineup"
)
LINEUP_COVERAGE_MAX_TOLERATED <- 3L
LINEUP_COVERAGE_DROPPED_FILE <- "lineup_coverage_dropped.csv"
# Files the ETL writes for this run's data-quality report and email, relative
# to the repo root. Not details/: the report empties that folder when it
# starts, which deleted these files before any check could read them.
ETL_RUN_FILES_DIR <- file.path("etl", "logs", "data_quality", "etl_run")

lineup_coverage_require_columns <- function(df, columns, label) {
  missing <- setdiff(columns, names(df))
  if (length(missing)) {
    stop(sprintf("Lineup coverage: %s missing column(s): %s", label,
                 paste(missing, collapse = ", ")), call. = FALSE)
  }
}

# Validate the actual ON players, rather than trusting n_on or a non-null hash.
lineup_coverage_dictionary <- function(lineups) {
  lineup_coverage_require_columns(lineups, c(
    "game_id", "team_id", "player_id", "is_on_verdict", "n_on", "lineup_hash"
  ), "lineups")
  lineups |>
    dplyr::filter(!is.na(lineup_hash), nzchar(lineup_hash)) |>
    dplyr::group_by(game_id, team_id, lineup_hash) |>
    dplyr::summarise(
      .valid = {
        players <- sort(unique(player_id[which(is_on_verdict == 1)]), na.last = TRUE)
        length(players) == 5L && all(!is.na(players) & players > 0) &&
          all(!is.na(n_on) & n_on == 5) &&
          identical(as.character(dplyr::first(lineup_hash)),
                    digest::digest(paste(players, collapse = "_"),
                                   algo = "md5", serialize = FALSE))
      },
      .groups = "drop"
    )
}

# Compare to cleaned SOURCE actions: checking pws alone misses rows lost before
# the join. Count mappings before validating hashes so duplicate matches fail.
gameplay_lineup_coverage_failures <- function(actions, pws, lineups) {
  key <- c("game_id", "id", "team_id")
  lineup_coverage_require_columns(actions,
    c(key, "quarter", "quarter_time", "type"), "actions")
  lineup_coverage_require_columns(pws, c(
    key, "quarter", "type", "segment_id", "team_id_defense",
    "lineup_hash_offense", "lineup_hash_defense"
  ), "pws")
  dictionary <- lineup_coverage_dictionary(lineups)
  expected <- actions |>
    dplyr::filter(type %in% LINEUP_COVERAGE_GAMEPLAY_TYPES) |>
    dplyr::select(dplyr::all_of(c(key, "quarter", "quarter_time", "type"))) |>
    dplyr::add_count(game_id, id, team_id, name = ".source_rows") |>
    dplyr::distinct()
  mapped <- pws |>
    dplyr::select(dplyr::all_of(c(
      key, "quarter", "type", "segment_id", "team_id_defense",
      "lineup_hash_offense", "lineup_hash_defense"
    ))) |>
    dplyr::add_count(game_id, id, team_id, name = ".mapped_rows") |>
    dplyr::rename(.mapped_quarter = quarter, .mapped_type = type) |>
    dplyr::left_join(
      dplyr::rename(dictionary, lineup_hash_offense = lineup_hash,
                    .offense_valid = .valid),
      by = c("game_id", "team_id", "lineup_hash_offense"),
      na_matches = "never"
    ) |>
    dplyr::left_join(
      dplyr::rename(dictionary, team_id_defense = team_id,
                    lineup_hash_defense = lineup_hash, .defense_valid = .valid),
      by = c("game_id", "team_id_defense", "lineup_hash_defense"),
      na_matches = "never"
    )
  checked <- dplyr::left_join(expected, mapped, by = key,
                             relationship = "many-to-many", na_matches = "never")
  if (!nrow(checked)) {
    checked$reason <- character(0)
    return(checked[, c(key, "quarter", "quarter_time", "type", "reason")])
  }
  checked$reason <- vapply(seq_len(nrow(checked)), function(i) {
    row <- checked[i, , drop = FALSE]
    reasons <- character(0)
    if (row$.source_rows != 1L) reasons <- c(reasons, "duplicate source action")
    if (is.na(row$.mapped_rows)) {
      reasons <- c(reasons, "missing staged action")
    } else {
      if (row$.mapped_rows != 1L) reasons <- c(reasons, "duplicate stint mapping")
      if (is.na(row$.mapped_quarter) || row$.mapped_quarter != row$quarter ||
          is.na(row$.mapped_type) || row$.mapped_type != row$type) {
        reasons <- c(reasons, "staged period/type differs from source")
      }
      if (is.na(row$segment_id)) reasons <- c(reasons, "missing segment")
      if (is.na(row$team_id_defense) || row$team_id_defense <= 0 ||
          is.na(row$team_id) || row$team_id <= 0 ||
          row$team_id_defense == row$team_id) {
        reasons <- c(reasons, "invalid opposing team")
      }
      if (!isTRUE(row$.offense_valid)) reasons <- c(reasons, "invalid offense lineup")
      if (!isTRUE(row$.defense_valid)) reasons <- c(reasons, "invalid defense lineup")
    }
    paste(reasons, collapse = "; ")
  }, character(1))
  checked |>
    dplyr::filter(nzchar(reason)) |>
    dplyr::select(dplyr::all_of(c(key, "quarter", "quarter_time", "type", "reason"))) |>
    dplyr::distinct() |>
    dplyr::arrange(game_id, quarter, id, team_id)
}

# TRUE per failure row that may be dropped: a tolerated type, only lineup
# reasons, and a game with at most LINEUP_COVERAGE_MAX_TOLERATED failing
# actions, every one of them tolerable. One fatal row fails its whole game.
lineup_coverage_tolerable <- function(failures) {
  if (!nrow(failures)) return(logical(0))
  reasons_ok <- vapply(strsplit(failures$reason, "; ", fixed = TRUE),
                       function(r) all(r %in% LINEUP_COVERAGE_TOLERATED_REASONS),
                       logical(1))
  row_ok <- failures$type %in% LINEUP_COVERAGE_TOLERATED_TYPES & reasons_ok
  action_key <- paste(failures$game_id, failures$id, failures$team_id)
  game_ok <- vapply(split(seq_len(nrow(failures)), failures$game_id), function(i) {
    all(row_ok[i]) && length(unique(action_key[i])) <= LINEUP_COVERAGE_MAX_TOLERATED
  }, logical(1))
  unname(game_ok[as.character(failures$game_id)])
}

# Returns pws without the tolerated rows (invisibly), with those rows in the
# "lineup_coverage_dropped" attribute; stops on any fatal failure.
assert_gameplay_lineup_coverage <- function(actions, pws, lineups,
                                           log_msg = NULL, diagnostic_dir = NULL) {
  failures <- gameplay_lineup_coverage_failures(actions, pws, lineups)
  log <- if (is.null(log_msg)) function(msg, level = "ERROR") invisible(NULL) else log_msg
  tolerable <- lineup_coverage_tolerable(failures)
  dropped <- failures[tolerable, , drop = FALSE]
  failures <- failures[!tolerable, , drop = FALSE]
  if (nrow(dropped)) {
    for (i in seq_len(nrow(dropped))) {
      row <- dropped[i, , drop = FALSE]
      log(sprintf(paste0("  lineup coverage: dropped from pws (no points or possession): ",
                         "game=%s Q%s clock=%s team=%s id=%s type=%s: %s"),
                  row$game_id, row$quarter, row$quarter_time, row$team_id,
                  row$id, row$type, row$reason), "WARN")
    }
    pws <- dplyr::anti_join(pws, dplyr::distinct(dropped, game_id, id, team_id),
                            by = c("game_id", "id", "team_id"))
  }
  attr(pws, "lineup_coverage_dropped") <- dropped
  if (!nrow(failures)) return(invisible(pws))
  for (i in seq_len(min(nrow(failures), 20L))) {
    row <- failures[i, , drop = FALSE]
    log(sprintf("  lineup coverage failed: game=%s Q%s clock=%s team=%s id=%s type=%s: %s",
                row$game_id, row$quarter, row$quarter_time, row$team_id,
                row$id, row$type, row$reason), "ERROR")
  }
  if (!is.null(diagnostic_dir)) {
    tryCatch({
      dir.create(diagnostic_dir, recursive = TRUE, showWarnings = FALSE)
      for (gid in unique(failures$game_id)) {
        path <- file.path(diagnostic_dir, sprintf("lineup_coverage_game_%s.csv", gid))
        utils::write.csv(failures[failures$game_id == gid, , drop = FALSE],
                         path, row.names = FALSE, na = "")
        log(sprintf("  lineup coverage diagnostic: %s", path), "ERROR")
      }
    }, error = function(e) {
      log(sprintf("  could not write lineup coverage diagnostic: %s", conditionMessage(e)), "WARN")
    })
  }
  examples <- utils::head(failures, 5L)
  message <- sprintf(
    "Gameplay lineup coverage failed: %d offending action(s); %s",
    nrow(dplyr::distinct(failures, game_id, id, team_id)),
    paste(sprintf("game=%s Q%s team=%s id=%s (%s)", examples$game_id,
                  examples$quarter, examples$team_id, examples$id, examples$reason),
          collapse = " | ")
  )
  stop(structure(list(message = message, call = NULL, failures = failures),
                 class = c("lineup_coverage_error", "error", "condition")))
}

# Append a committed game's dropped rows to this run's file. Call only after
# the commit, so the file never names a game that was rolled back; the ETL
# deletes it when a run starts, so it describes one run.
record_lineup_coverage_dropped <- function(dropped, diagnostic_dir) {
  if (is.null(dropped) || !nrow(dropped)) return(invisible(FALSE))
  dir.create(diagnostic_dir, recursive = TRUE, showWarnings = FALSE)
  path <- file.path(diagnostic_dir, LINEUP_COVERAGE_DROPPED_FILE)
  utils::write.table(as.data.frame(dropped), path, sep = ",", row.names = FALSE,
                     na = "", qmethod = "double", append = file.exists(path),
                     col.names = !file.exists(path))
  invisible(TRUE)
}

# Games the ETL rolled back in this run, one row each, for the data-quality
# report and the ETL email. The ETL deletes the file when a run starts.
# `headline` is the one sentence both show; build it here only.
ROLLED_BACK_GAMES_FILE <- "rolled_back_games.csv"
# Every game a write run published or rolled back. The ETL workflow closes
# the "Game N not loaded" issue of a game listed here as published.
RUN_GAMES_FILE <- "run_games.csv"

#' One row describing why game `game_id` was rolled back.
#'
#' A lineup coverage failure names its first failing play (lowest period, then
#' id); any other error gives its message only.
rolled_back_game_row <- function(game_id, err) {
  failures <- if (inherits(err, "lineup_coverage_error")) err$failures else NULL
  if (!is.null(failures) && nrow(failures)) {
    failures <- failures[failures$game_id == game_id, , drop = FALSE]
  }
  message <- gsub("[\r\n]+", " ", conditionMessage(err))
  if (is.null(failures) || !nrow(failures)) {
    return(data.frame(
      game_id = as.integer(game_id), quarter = NA_integer_, quarter_time = NA_character_,
      team_id = NA_integer_, id = NA_integer_, type = NA_character_, reason = NA_character_,
      failing_plays = NA_integer_, message = message,
      headline = sprintf("Game %s not loaded: %s", game_id, substr(message, 1, 160)),
      stringsAsFactors = FALSE
    ))
  }
  first <- failures[order(failures$quarter, failures$id), , drop = FALSE][1, ]
  n <- nrow(unique(failures[, c("game_id", "id", "team_id")]))
  period <- if (first$quarter <= 4) sprintf("Q%d", first$quarter) else sprintf("OT%d", first$quarter - 4)
  # The lineup reasons all mean one thing; anything else is named.
  reasons <- strsplit(first$reason, "; ", fixed = TRUE)[[1]]
  problem <- if (all(reasons %in% LINEUP_COVERAGE_TOLERATED_REASONS)) "has no lineup" else
    sprintf("failed: %s", first$reason)
  data.frame(
    game_id = as.integer(game_id), quarter = as.integer(first$quarter),
    quarter_time = as.character(first$quarter_time), team_id = as.integer(first$team_id),
    id = as.integer(first$id), type = as.character(first$type), reason = as.character(first$reason),
    failing_plays = as.integer(n), message = message,
    headline = sprintf("Game %s not loaded: %s %s %s by team %s (id %s) %s%s",
                       game_id, period, first$quarter_time, first$type, first$team_id, first$id,
                       problem, if (n > 1) sprintf(" (%d plays)", n) else ""),
    stringsAsFactors = FALSE
  )
}

#' Append one rolled-back game to this run's file.
record_rolled_back_game <- function(row, dir) {
  dir.create(dir, recursive = TRUE, showWarnings = FALSE)
  path <- file.path(dir, ROLLED_BACK_GAMES_FILE)
  utils::write.table(row, path, sep = ",", row.names = FALSE, na = "",
                     qmethod = "double", append = file.exists(path),
                     col.names = !file.exists(path), fileEncoding = "UTF-8")
  invisible(path)
}

#' This run's rolled-back games; an empty frame when there were none.
read_rolled_back_games <- function(dir) {
  path <- file.path(dir, ROLLED_BACK_GAMES_FILE)
  if (!file.exists(path)) {
    return(data.frame(game_id = integer(0), headline = character(0), stringsAsFactors = FALSE))
  }
  utils::read.csv(path, stringsAsFactors = FALSE, encoding = "UTF-8")
}

#' Write this run's games: `published` and `rolled_back` (game ids).
record_run_games <- function(published, rolled_back, dir) {
  dir.create(dir, recursive = TRUE, showWarnings = FALSE)
  published <- sort(unique(as.integer(published)))
  rolled_back <- setdiff(sort(unique(as.integer(rolled_back))), published)
  out <- data.frame(
    game_id = c(published, rolled_back),
    status = c(rep("published", length(published)), rep("rolled_back", length(rolled_back))),
    stringsAsFactors = FALSE
  )
  path <- file.path(dir, RUN_GAMES_FILE)
  utils::write.csv(out, path, row.names = FALSE)
  invisible(path)
}

# basketball_test.etl_unloaded_games (sql/migrations/2026-12-16_etl_unloaded_games.sql):
# the rolled-back games the web Game Logs shows as "Not loaded: PBP error". Written
# outside the game's rolled-back transaction, from its schedule row
# (`game_sched`, after map_pbp_schedule_teams(): pbp_team1 is home).
record_unloaded_game <- function(con, schema, game_sched, reason) {
  s <- game_sched[1, , drop = FALSE]
  col <- function(name, cast = as.integer) if (name %in% names(s)) cast(s[[name]]) else cast(NA)
  DBI::dbExecute(con, sprintf(
    'INSERT INTO "%s".etl_unloaded_games
       (game_id, game_year, game_date, gn, game_type, home_team_id, away_team_id, reason)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
     ON CONFLICT (game_id) DO UPDATE SET
       game_year = EXCLUDED.game_year, game_date = EXCLUDED.game_date,
       gn = EXCLUDED.gn, game_type = EXCLUDED.game_type,
       home_team_id = EXCLUDED.home_team_id, away_team_id = EXCLUDED.away_team_id,
       reason = EXCLUDED.reason, last_failed_at = now()', schema),
    params = list(col("game_id"), col("game_year"), col("game_date", as.Date), col("gn"),
                  col("game_type"), col("pbp_team1"), col("pbp_team2"), as.character(reason)))
}

# The games a run published are loaded: their rows go.
clear_unloaded_games <- function(con, schema, game_ids) {
  game_ids <- unique(as.integer(game_ids))
  if (!length(game_ids)) return(invisible(0L))
  DBI::dbExecute(con, sprintf(
    'DELETE FROM "%s".etl_unloaded_games WHERE game_id = ANY($1::int4[])', schema),
    params = list(paste0("{", paste(game_ids, collapse = ","), "}")))
}
