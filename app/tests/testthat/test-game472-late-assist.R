# Game 472 (2026-12-13): the assist of the game's first basket (shot 4720017,
# Q1 09:43) was entered at half-time, so its id (4720414) sits between the Q3
# opening OUT and IN substitutions. Lineups are matched on quarter and action
# id, so it had none and the coverage gate rolled the game back. The correction
# moves it, and only it, next to its shot. Rows are copied from the feed.
game472_correction_fn <- function() {
  env <- new.env(parent = globalenv())
  wanted <- c("KNOWN_LATE_ENTRY_CORRECTIONS", "apply_known_late_entry_corrections")
  assignments <- Filter(function(e) is.call(e) && identical(e[[1]], as.name("<-")) &&
    as.character(e[[2]]) %in% wanted,
    parse(repo_file("..", "etl", "etl_onoff.R"), keep.source = FALSE))
  expect_length(assignments, length(wanted))
  invisible(lapply(assignments, eval, envir = env))
  env$apply_known_late_entry_corrections
}

game472_rows <- function() data.frame(
  id = c(4720013L, 4720016L, 4720017L, 4720018L, 4720413L, 4720414L, 4720415L),
  quarter = c(1L, 1L, 1L, 1L, 3L, 1L, 3L),
  quarter_time = c("10:00", "09:43", "09:43", "09:32", "10:00", "10:00", "10:00"),
  type = c("substitution", "clock", "shot", "shot", "substitution", "assist", "substitution"),
  parent_action_id = c(0L, 0L, 0L, 0L, 0L, 4720017L, 0L)
)

test_that("game 472 moves only the late assist, next to its shot", {
  correct <- game472_correction_fn()
  rows <- game472_rows()
  fixed <- correct(rows, 472L)
  expect_identical(fixed$id[6], 4720016L)
  expect_identical(fixed$quarter_time[6], "09:43")
  expect_identical(fixed[-6, ], rows[-6, ])
  expect_identical(fixed[6, c("quarter", "type", "parent_action_id")],
                   rows[6, c("quarter", "type", "parent_action_id")])
  # One non-clock row per id once the loader drops the clock rows.
  expect_false(any(duplicated(fixed$id[fixed$type != "clock"])))
  # Idempotent, and scoped to game 472.
  expect_identical(correct(fixed, 472L), fixed)
  expect_identical(correct(rows, 471L), rows)
})

test_that("a changed feed is left alone with a warning", {
  correct <- game472_correction_fn()
  moved <- game472_rows(); moved$quarter_time[6] <- "09:41"
  expect_warning(out <- correct(moved, 472L), "game 472")
  expect_identical(out, moved)
  # The free id now holds a play: moving the assist there would overwrite it.
  taken <- game472_rows(); taken$type[2] <- "foul"
  expect_warning(out <- correct(taken, 472L), "game 472")
  expect_identical(out, taken)
})
