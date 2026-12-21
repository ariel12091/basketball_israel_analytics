# late_entered_plays() / move_late_entered_plays() (etl/etl_onoff.R): a play
# linked to another (assist, rebound, foul, free throw ...) and entered after
# its quarter was over keeps its quarter but takes the id and clock of the
# moment of entry. Game 472
# (2026-12-13): the assist of the Q1 09:43 basket sat between the Q3 opening
# substitutions, had no lineup, and the coverage gate rolled the game back.
late_entry_env <- function() {
  env <- new.env(parent = globalenv())
  wanted <- c("LATE_ENTRY_MAX_ID_DISTANCE", "LATE_ENTRY_CLOCK_GAP_SECONDS", "pbp_clock_seconds", "free_ids_at_clock",
              "late_entered_plays", "move_late_entered_plays")
  assignments <- Filter(function(e) is.call(e) && identical(e[[1]], as.name("<-")) &&
    as.character(e[[2]])[1] %in% wanted,
    parse(repo_file("..", "etl", "etl_onoff.R"), keep.source = FALSE))
  expect_length(assignments, length(wanted))
  invisible(lapply(assignments, eval, envir = env))
  env
}

rows <- function(...) {
  x <- rbind.data.frame(...)
  names(x) <- c("id", "quarter", "quarter_time", "type", "parent_action_id")
  x$id <- as.integer(x$id); x$quarter <- as.integer(x$quarter)
  x$parent_action_id <- as.integer(x$parent_action_id)
  x
}

# Copied from the feed of game 472.
game472 <- function() rows(
  list(4720013, 1, "10:00", "substitution", 0),
  list(4720016, 1, "09:43", "clock", 0),
  list(4720017, 1, "09:43", "shot", 0),
  list(4720018, 1, "09:32", "shot", 0),
  list(4720413, 3, "10:00", "substitution", 0),
  list(4720414, 1, "10:00", "assist", 4720017),
  list(4720415, 3, "10:00", "substitution", 0)
)

test_that("game 472: only the late assist moves, beside its shot", {
  env <- late_entry_env()
  x <- game472()
  expect_message(fixed <- env$move_late_entered_plays(x, 472L), "4720414 -> 4720016")
  expect_identical(fixed$id[6], 4720016L)
  expect_identical(fixed$quarter_time[6], "09:43")
  expect_identical(fixed[-6, ], x[-6, ])
  # One row per id once clean_actions() drops the clock rows.
  expect_false(any(duplicated(fixed$id[fixed$type != "clock"])))
  expect_identical(env$move_late_entered_plays(fixed, 472L), fixed)
})

test_that("game 211: the Q4 assist entered after overtime no longer overlaps it", {
  # Copied from the feed. The overlap kept the game out of the overtime lineup
  # recovery, and its first 4:37 of overtime (23 points) out of every stat.
  env <- late_entry_env()
  x <- rows(
    list(2110684, 4, "05:20", "turnover", 0),
    list(2110685, 4, "05:18", "clock", 0),
    list(2110686, 4, "05:13", "foul", 0),
    list(2110687, 4, "05:13", "foul-drawn", 2110686),
    list(2110688, 4, "05:13", "substitution", 0),
    list(2110690, 4, "05:13", "freeThrow", 2110686),
    list(2110801, 4, "00:00", "quarter", 0),
    list(2110802, 5, "05:00", "quarter", 0),
    list(2110804, 5, "04:46", "foul", 0),
    list(2110902, 4, "00:00", "assist", 2110686),
    list(2110903, 5, "00:00", "quarter", 0)
  )
  expect_message(fixed <- env$move_late_entered_plays(x, 211L), "2110902 -> 2110685")
  expect_lt(max(fixed$id[fixed$quarter == 4L]), min(fixed$id[fixed$quarter == 5L]))
  ot <- new.env(parent = globalenv())
  sys.source(repo_file("..", "etl", "ot_lineup_recovery.R"), envir = ot)
  expect_false(211L %in% ot$OT_LINEUP_RECOVERY_EXCLUDED_GAMES)
})

test_that("a late rebound follows its miss and never crosses a substitution", {
  env <- late_entry_env()
  x <- rows(
    list(10, 1, "01:00", "shot", 0),       # id 9 is free but before the miss
    list(11, 1, "00:58", "deflection", 0),
    list(12, 1, "00:57", "clock", 0),
    list(13, 1, "00:50", "substitution", 0),
    list(20, 2, "10:00", "quarter", 0),
    list(21, 1, "10:00", "rebound", 10))
  expect_message(fixed <- env$move_late_entered_plays(x, 1L), "21 -> 12")
  expect_identical(fixed$quarter_time[6], "01:00")
  # No free id between the miss and the substitution: left alone, and said so.
  x$type[3] <- "foul"
  expect_warning(out <- env$move_late_entered_plays(x, 1L), "no free id")
  expect_identical(out, x)
})

test_that("a free-throw rebound goes after the last free throw of its trip", {
  env <- late_entry_env()
  x <- rows(
    list(10, 1, "01:00", "foul", 0),
    list(12, 1, "01:00", "freeThrow", 10),
    list(13, 1, "01:00", "substitution", 0),
    list(14, 1, "00:59", "freeThrow", 10),
    list(30, 2, "10:00", "quarter", 0),
    list(31, 1, "10:00", "rebound", 10))
  expect_message(fixed <- env$move_late_entered_plays(x, 1L), "31 -> 15")
  expect_identical(fixed$quarter_time[6], "00:59")
})

test_that("a late entry goes back to its play whatever clock it was entered at", {
  env <- late_entry_env()
  # Game 462: the foul drawn missing from a Q2 04:25 foul, entered at Q3 02:21.
  x <- rows(
    list(4620337, 2, "04:25", "foul", 0),
    list(4620636, 3, "02:22", "shot", 0),
    list(4620637, 2, "02:21", "foul-drawn", 4620337),
    list(4620638, 3, "02:21", "substitution", 0))
  expect_message(fixed <- env$move_late_entered_plays(x, 462L), "4620637 -> 4620338")
  expect_identical(fixed$quarter, x$quarter)
  expect_identical(fixed$quarter_time[3], "04:25")
})

test_that("a late free throw and its rebound keep their order and stay in their play", {
  env <- late_entry_env()
  x <- rows(
    list(10, 2, "00:30", "shot", 0),
    list(11, 2, "00:30", "foul", 10),
    list(14, 2, "00:20", "shot", 0),
    list(30, 3, "05:07", "timeout", 0),
    list(31, 2, "05:07", "freeThrow", 10),
    list(32, 2, "05:05", "rebound", 10))
  fixed <- suppressMessages(env$move_late_entered_plays(x, 1L))
  expect_identical(fixed$id[5:6], c(12L, 13L))
  # One gap only: the free throw takes it, the rebound never jumps the next shot.
  x$id[3] <- 13L
  expect_warning(fixed <- suppressMessages(env$move_late_entered_plays(x, 1L)), "no free id")
  expect_identical(fixed$id[5:6], c(12L, 32L))
})

test_that("plays logged on time, and feeds that repeat ids, are untouched", {
  env <- late_entry_env()
  y <- rows(list(1, 1, "00:01", "shot", 0), list(2, 1, "00:00", "rebound", 1),
            list(3, 2, "10:00", "quarter", 0))
  expect_identical(env$move_late_entered_plays(y, 1L), y)
  x <- game472()
  x <- rbind(x, x[7, ])
  expect_identical(env$move_late_entered_plays(x, 472L), x)
})

# Copied from the feed of game 482 (2026-12-20): a Q1 03:48 miss and its
# offensive rebound, entered in the Q2 08:53 timeout. The miss has no link, so
# only its clock says where it belongs.
game482 <- function() rows(
  list(4820110, 1, "04:08", "shot", 0),
  list(4820111, 1, "04:08", "assist", 4820110),
  list(4820112, 1, "04:06", "clock", 0),
  list(4820113, 1, "03:50", "clock", 0),
  list(4820114, 1, "03:47", "shot", 0),
  list(4820116, 1, "03:47", "rebound", 4820114),
  list(4820214, 2, "08:53", "timeout", 0),
  list(4820216, 1, "03:48", "shot", 0),
  list(4820217, 1, "03:48", "rebound", 4820216),
  list(4820218, 2, "08:53", "deflection", 0),
  list(4820219, 2, "08:52", "clock", 0),
  list(4820220, 2, "08:45", "shot", 0)
)

test_that("game 482: a late miss with no link goes back by its clock, its rebound with it", {
  env <- late_entry_env()
  x <- game482()
  expect_message(fixed <- env$move_late_entered_plays(x, 482L), "moved 2 play")
  expect_identical(fixed$id[8:9], c(4820112L, 4820113L))
  expect_identical(fixed$quarter_time[8:9], c("03:48", "03:48"))
  # The link follows the shot to its new id.
  expect_identical(fixed$parent_action_id[9], 4820112L)
  expect_identical(fixed[-(8:9), ], x[-(8:9), ])
  expect_false(any(duplicated(fixed$id[fixed$type != "clock"])))
  expect_identical(env$move_late_entered_plays(fixed, 482L), fixed)
})

test_that("a late miss and its rebound move together or not at all", {
  env <- late_entry_env()
  x <- game482()
  x$type[3] <- "deflection"  # one free id left for the two of them
  expect_warning(out <- env$move_late_entered_plays(x, 482L), "no free id")
  expect_identical(out, x)
})

test_that("an unlinked play whose clock is near the moment of entry is not moved by clock", {
  # Its label may be what is wrong (game 402), so the clock proves nothing.
  env <- late_entry_env()
  for (clock in c("08:53", "08:50", "08:40")) {
    x <- game482()
    x$quarter_time[8:9] <- clock
    expect_warning(out <- env$move_late_entered_plays(x, 482L), "left as")
    expect_identical(out, x)
  }
})

test_that("a late unlinked play goes before the substitutions of its own dead ball", {
  env <- late_entry_env()
  x <- rows(
    list(10, 1, "04:00", "shot", 0),
    list(13, 1, "03:48", "substitution", 0),
    list(15, 1, "03:40", "shot", 0),
    list(30, 2, "08:53", "timeout", 0),
    list(31, 1, "03:48", "foul", 0),
    list(32, 2, "08:45", "shot", 0))
  expect_message(fixed <- env$move_late_entered_plays(x, 1L), "31 -> 12")
})

# Copied from the feed of game 477 (2026-12-21): a Q3 00:28 blocked shot and
# its team rebound, entered in Q4. At 00:28 the foul came after them, and its
# two free throws had four substitutions between them, the shooter going out.
game477 <- function() rows(
  list(4770571, 3, "00:48", "shot", 0),
  list(4770572, 3, "00:48", "rebound", 4770571),
  list(4770573, 3, "00:37", "clock", 0),
  list(4770576, 3, "00:28", "foul", 0),
  list(4770577, 3, "00:28", "foul-drawn", 4770576),
  list(4770578, 3, "00:28", "freeThrow", 4770576),
  list(4770579, 3, "00:28", "substitution", 0),
  list(4770582, 3, "00:28", "substitution", 0),
  list(4770583, 3, "00:28", "freeThrow", 4770576),
  list(4770586, 3, "00:05", "turnover", 0),
  list(4770590, 3, "00:00", "quarter", 0),
  list(4770591, 4, "10:00", "quarter", 0),
  list(4770682, 4, "05:31", "timeout", 0),
  list(4770683, 3, "00:28", "shot", 0),
  list(4770685, 3, "00:28", "block", 4770683),
  list(4770686, 3, "00:28", "rebound", 4770683),
  list(4770687, 4, "05:30", "clock", 0),
  list(4770689, 4, "05:10", "shot", 0)
)

test_that("game 477: a late shot goes before the foul at its clock, not into the free throws", {
  env <- late_entry_env()
  x <- game477()
  expect_message(fixed <- env$move_late_entered_plays(x, 477L), "moved 3 play")
  expect_identical(fixed$id[14:16], c(4770573L, 4770574L, 4770575L))
  expect_identical(fixed$parent_action_id[15:16], c(4770573L, 4770573L))
  expect_identical(fixed[-(14:16), ], x[-(14:16), ])
  expect_false(any(duplicated(fixed$id[fixed$type != "clock"])))
  expect_identical(env$move_late_entered_plays(fixed, 477L), fixed)
})
