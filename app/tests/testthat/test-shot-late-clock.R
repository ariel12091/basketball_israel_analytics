library(testthat)

source(repo_file("..", "etl", "shot_late_clock.R"), local = TRUE)

late_actions <- function(flag, type = rep("shot", length(flag)),
                         id = seq_along(flag) + 4700000L) {
  data.frame(
    game_id = 470L,
    id = as.integer(id),
    type = type,
    parameters_last_seconds = flag,
    stringsAsFactors = FALSE
  )
}

test_that("late_clock_rows keeps one row per flagged shot, other plays left out", {
  rows <- late_clock_rows(late_actions(
    c(TRUE, FALSE, TRUE, NA),
    type = c("shot", "shot", "rebound", "shot")
  ))
  expect_equal(rows$id, c(4700001L, 4700002L))
  expect_equal(rows$is_late_clock, c(TRUE, FALSE))
  expect_type(rows$game_id, "integer")
})

test_that("late_clock_rows reads the flag written as text or a number", {
  rows <- late_clock_rows(late_actions(c("true", "FALSE", "1", "0", "", NA)))
  expect_equal(rows$is_late_clock, c(TRUE, FALSE, TRUE, FALSE))
})

test_that("a game from before the flag existed gives no rows", {
  old <- late_actions(c(TRUE, FALSE))
  old$parameters_last_seconds <- NULL
  expect_equal(nrow(late_clock_rows(old)), 0L)
  expect_named(late_clock_rows(old), c("game_id", "id", "is_late_clock"))
})

test_that("an unknown flag value stops the load instead of being dropped", {
  expect_error(late_clock_rows(late_actions(c("true", "maybe"))), "maybe")
})

test_that("a shot repeated with the same flag is kept once (game 471's feed repeats a row)", {
  rows <- late_clock_rows(late_actions(c(FALSE, FALSE, TRUE), id = c(5L, 5L, 6L)))
  expect_equal(rows$id, c(5L, 6L))
  expect_equal(rows$is_late_clock, c(FALSE, TRUE))
})

test_that("a shot id with two different flags stops the load", {
  expect_error(
    late_clock_rows(late_actions(c(TRUE, FALSE), id = c(5L, 5L))),
    "two different"
  )
})
