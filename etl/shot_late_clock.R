# Late-shot-clock flags.
#
# basket.co.il's feed marks each shot with `parameters.lastSeconds` (a shot
# taken late in the shot clock) on every game since 2026-11-14; earlier games
# do not carry it (docs/box_score_data_study_2026-11-19.md). actions_clean has
# no column for it and is emptied after each run, so the flag is kept in
# basketball_test.shot_zones.is_late_clock, next to the corner-3 flag, written
# inside the game's own load transaction. NULL = the feed did not carry it
# ("not known"), never "not late".

late_clock_flag <- function(x) {
  if (is.logical(x)) return(x)
  v <- tolower(trimws(as.character(x)))
  v[!is.na(v) & v == ""] <- NA
  known <- c("true" = TRUE, "1" = TRUE, "false" = FALSE, "0" = FALSE)
  bad <- unique(v[!is.na(v) & !v %in% names(known)])
  if (length(bad)) {
    stop(sprintf("late-clock flag has unknown value(s): %s", paste(bad, collapse = ", ")),
         call. = FALSE)
  }
  unname(known[v])
}

# One row per shot whose feed row carries the flag. `actions` is the cleaned
# action frame (clean_actions(): game_id, id, type, parameters_last_seconds).
late_clock_rows <- function(actions) {
  empty <- data.frame(game_id = integer(0), id = integer(0), is_late_clock = logical(0))
  if (!nrow(actions) || !"parameters_last_seconds" %in% names(actions)) return(empty)
  flag <- late_clock_flag(actions$parameters_last_seconds)
  keep <- actions$type %in% "shot" & !is.na(flag)
  if (!any(keep)) return(empty)
  out <- data.frame(
    game_id = as.integer(actions$game_id[keep]),
    id = as.integer(actions$id[keep]),
    is_late_clock = flag[keep]
  )
  # The feed sometimes repeats a whole row (game 471, shot 4710350): keep one.
  # The same shot with two different flags cannot be resolved, so it stops.
  out <- unique(out)
  dup <- duplicated(out[c("game_id", "id")])
  if (any(dup)) {
    stop(sprintf("late-clock flag: shot id %s in game %s has two different flags",
                 out$id[dup][1], out$game_id[dup][1]), call. = FALSE)
  }
  rownames(out) <- NULL
  out
}

# Replace these games' late-clock flags with `rows`, leaving is_corner3 alone
# (a re-loaded game never keeps a stale flag). A shot gets a shot_zones row
# when it has either flag; one left with neither is removed. Returns the
# number of flags written.
write_late_clock_flags <- function(con, schema, game_ids, rows) {
  game_ids <- sort(unique(as.integer(game_ids)))
  if (!length(game_ids)) return(0L)
  arr <- function(x) paste0("{", paste(x, collapse = ","), "}")
  tbl <- sprintf('"%s"."shot_zones"', schema)
  DBI::dbExecute(con, sprintf(
    "UPDATE %s SET is_late_clock = NULL
     WHERE game_id = ANY($1::int4[]) AND is_late_clock IS NOT NULL", tbl),
    params = list(arr(game_ids)))
  rows <- rows[rows$game_id %in% game_ids, , drop = FALSE]
  if (nrow(rows)) {
    DBI::dbExecute(con, sprintf(
      "INSERT INTO %s (game_id, id, is_late_clock)
       SELECT * FROM unnest($1::int4[], $2::int4[], $3::bool[])
       ON CONFLICT (game_id, id) DO UPDATE SET is_late_clock = EXCLUDED.is_late_clock", tbl),
      params = list(arr(rows$game_id), arr(rows$id), arr(tolower(rows$is_late_clock))))
  }
  DBI::dbExecute(con, sprintf(
    "DELETE FROM %s WHERE game_id = ANY($1::int4[])
       AND is_corner3 IS NULL AND is_late_clock IS NULL", tbl),
    params = list(arr(game_ids)))
  nrow(rows)
}
