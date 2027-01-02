library(testthat)

# Player rating (docs/shared_definitions.md, "Value", "Leverage value", "PIR";
# design docs/superpowers/specs/2026-12-25-player-rating-design.md).
# player_rating_plays() must walk exactly as player_wpa_plays() does: the same
# credit rows without the five-way defensive share. Reads the newest
# RATING_NIGHTLY_GAMES games of each league (default 5).

skip_if_not(identical(Sys.getenv("RUN_DB_TESTS"), "1"))
skip_if_not_installed("DBI")
skip_if_not_installed("RPostgres")

pg_env <- c("PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASS")
missing_env <- pg_env[!nzchar(Sys.getenv(pg_env))]
if (length(missing_env)) skip(paste("Missing DB env:", paste(missing_env, collapse = ", ")))

con <- db_test_connect(
  RPostgres::Postgres(),
  host = Sys.getenv("PG_HOST"),
  port = as.integer(Sys.getenv("PG_PORT")),
  dbname = Sys.getenv("PG_DB"),
  user = Sys.getenv("PG_USER"),
  password = Sys.getenv("PG_PASS"),
  sslmode = Sys.getenv("PG_SSLMODE", unset = "require"),
  bigint = "numeric"
)
on.exit(DBI::dbDisconnect(con), add = TRUE)
q <- function(sql, params = NULL) DBI::dbGetQuery(con, sql, params = params)
n_games <- as.integer(Sys.getenv("RATING_NIGHTLY_GAMES", "5"))

rating_games <- function(lg) {
  if (lg == "il") {
    q(sprintf("SELECT game_id FROM basketball_test.final_schedule_mv
               WHERE is_home AND has_won IS NOT NULL AND game_year IN (%s)
               ORDER BY game_date DESC, game_id DESC LIMIT %d", paste(db_test_seasons(), collapse = ","), n_games))$game_id
  } else {
    q(sprintf("SELECT game_id FROM euroleague.final_schedule
               WHERE is_home AND has_won IS NOT NULL AND game_year IN (%s)
               ORDER BY game_date DESC, game_id DESC LIMIT %d", paste(db_test_euro_seasons(), collapse = ","), n_games))$game_id
  }
}
key <- function(d) paste(d$action_id, d$player_id, d$kind)

for (lg in c("il", "euro")) {
  test_that(sprintf("player_rating_plays walks as player_wpa_plays does (%s)", lg), {
    for (g in rating_games(lg)) {
      r <- q("SELECT action_id, player_id, kind, val, lev, wpa FROM basketball_test.player_rating_plays($1::text, $2::int4)", list(lg, g))
      w <- q("SELECT action_id, player_id, kind, wpa FROM basketball_test.player_wpa_plays($1::text, $2::int4)
               WHERE line = 'player' AND kind NOT LIKE 'opponent %'", list(lg, g))
      m <- match(key(w), key(r))
      expect_equal(sum(is.na(m)), 0, info = sprintf("game %s: WPA credit rows missing from the rating walk", g))
      expect_lt(max(abs(r$wpa[m[!is.na(m)]] - w$wpa[!is.na(m)]), 0), 1e-12)
      extra <- setdiff(seq_len(nrow(r)), m)
      expect_equal(sum(abs(r$wpa[extra]) >= 1e-12), 0, info = sprintf("game %s: rating rows WPA does not have", g))
      expect_true(all(is.finite(r$val) & is.finite(r$lev) & r$lev > 0), info = sprintf("game %s", g))
    }
  })
}

# The per-game table equals its action rows for every rating count, and keeps
# every credit of the walk (Israeli here, EuroLeague below).
RATING_COLS <- c("pf", "fd", "blka", "used_poss", "val_raw", "lev_raw", "lev_abs_w", "val_abs")
test_that("player_traditional_by_game equals its action rows and keeps every credit (il)", {
  for (g in rating_games("il")) {
    t <- q(sprintf("SELECT team_id, player_id, %s FROM basketball_test.player_traditional_by_game WHERE game_id = $1",
                   paste(sprintf("sum(%s)::float8 AS %s", RATING_COLS, RATING_COLS), collapse = ", ")) |>
             sub(pattern = "WHERE game_id = \\$1", replacement = "WHERE game_id = $1 GROUP BY team_id, player_id"), list(g))
    a <- q(sprintf("SELECT team_id, action_player_id AS player_id, %s FROM basketball_test.player_stats_actions_by_game
                    WHERE game_id = $1 AND action_player_id > 0 GROUP BY team_id, action_player_id",
                   paste(sprintf("sum(%s)::float8 AS %s", RATING_COLS, RATING_COLS), collapse = ", ")), list(g))
    m <- merge(t, a, by = c("team_id", "player_id"), all = TRUE, suffixes = c(".t", ".a"))
    m[is.na(m)] <- 0
    for (k in RATING_COLS)
      expect_lt(max(abs(m[[paste0(k, ".t")]] - m[[paste0(k, ".a")]])), 1e-9, label = sprintf("game %s %s", g, k))
    walk <- q("SELECT coalesce(sum(val), 0) AS v FROM basketball_test.player_rating_plays('il', $1::int4)", list(g))$v
    expect_lt(abs(sum(t$val_raw) - walk), 1e-9, label = sprintf("game %s credit kept", g))
  }
})

# EuroLeague: the per-game table equals the action view's rating counts, and
# keeps every credit of the walk (euroleague/sql/074_player_rating.sql).
test_that("euroleague player_traditional_by_game equals its action rows and keeps every credit", {
  sums <- paste(sprintf("sum(%s)::float8 AS %s", RATING_COLS, RATING_COLS), collapse = ", ")
  for (g in rating_games("euro")) {
    t <- q(sprintf("SELECT team_id, player_id, %s FROM euroleague.player_traditional_by_game
                    WHERE game_id = $1 GROUP BY team_id, player_id", sums), list(g))
    a <- q(sprintf("SELECT team_id, action_player_id AS player_id, %s FROM euroleague.player_stats_action_context
                    WHERE game_id = $1 AND action_player_id IS NOT NULL GROUP BY team_id, action_player_id", sums), list(g))
    expect_gt(nrow(t), 0, label = sprintf("game %s rows", g))
    m <- merge(t, a, by = c("team_id", "player_id"), all = TRUE, suffixes = c(".t", ".a"))
    m[is.na(m)] <- 0
    for (k in RATING_COLS)
      expect_lt(max(abs(m[[paste0(k, ".t")]] - m[[paste0(k, ".a")]])), 1e-9, label = sprintf("game %s %s", g, k))
    walk <- q("SELECT coalesce(sum(val), 0) AS v FROM basketball_test.player_rating_plays('euro', $1::int4)", list(g))$v
    expect_lt(abs(sum(t$val_raw) - walk), 1e-9, label = sprintf("game %s credit kept", g))
  }
})

# The standard clutch window gives the same ratings on both paths: the stored
# standard-window table and the custom window at the same bounds (5 points,
# 300 seconds) read from the action rows. A refit or a refresh that reaches one
# and not the other breaks this (review of 2026-12-25).
RC <- c("pir", "value", "lev_value")
path_gap <- function(a, b) {
  m <- merge(a[c("team_id", "player_id", RC)], b[c("team_id", "player_id", RC)], by = c("team_id", "player_id"))
  list(n = nrow(m), only = nrow(a) + nrow(b) - 2 * nrow(m),
       gap = max(vapply(RC, function(k) max(abs(as.numeric(m[[paste0(k, ".x")]]) - as.numeric(m[[paste0(k, ".y")]])), 0), 0)))
}
IL_TYPES <- "$1::int4,$2::date,$3::date,$4::text,$5::text,$6::text,$7::text,$8::text,$9::text,$10::int4,$11::text,$12::int4,$13::text,$14::int4,$15::bool,$16::int4,$17::int4,$18::int4"
for (gy in db_test_seasons()) {
  test_that(sprintf("standard and custom clutch paths agree, and ratings are centred (il %d)", gy), {
    start <- q("SELECT basketball_test.season_start_date($1::int4)::text AS d", list(gy))$d
    args <- list(gy, start, sprintf("%d-07-01", gy), NA, NA, NA, "all", "all", "all", NA, "net", 5L, "all", 300L, FALSE, NA, NA, NA)
    std <- q(sprintf("SELECT * FROM basketball_test.get_player_traditional_from_games(%s)", IL_TYPES), args)
    cus <- q(sprintf("SELECT * FROM basketball_test.get_player_traditional_custom_clutch(%s)", IL_TYPES), args)
    g <- path_gap(std, cus)
    expect_gt(g$n, 0)
    expect_equal(g$only, 0)
    expect_lt(g$gap, 1e-9)
    # Centring holds over every player on the floor (the constants' population).
    cen <- function(tb, mm, mt) q(sprintf("
      SELECT abs(sum(rf.value)) / sum(abs(rf.value)) AS v, abs(sum(rf.lev_value)) / sum(abs(rf.lev_value)) AS l
      FROM (SELECT t.team_id, t.player_id, sum(t.val_raw) AS v, sum(t.lev_raw) AS l,
                   sum(t.used_poss)::int4 AS u, sum(t.poss_on_floor)::int4 AS p
              FROM basketball_test.%s t
              JOIN basketball_test.schedule s ON s.game_id = t.game_id
              JOIN basketball_test.season_starts ss ON ss.game_year = s.game_year AND s.game_date >= ss.start_date
             WHERE s.game_year = $1 GROUP BY 1, 2) x
      CROSS JOIN basketball_test.player_rating_constants($1::int4, $2::int4, 'all', $3::int4) c
      CROSS JOIN LATERAL basketball_test.player_rating_finish(x.v, x.l, x.u, x.p, c.k_val, c.k_lev, c.n, c.u) rf", tb),
      list(gy, mm, mt))
    expect_lt(max(unlist(cen("player_traditional_by_game", NA, NA))), 1e-9)
    expect_lt(max(unlist(cen("default_clutch_player_totals_by_game", 5L, 300L))), 1e-9)
  })
}
EL_BASE <- "$1::text,$2::int4,NULL::date,NULL::date,NULL::text,NULL::text,NULL::text,'all','all',NULL::text,NULL::int4,NULL::text"
for (gy in db_test_euro_seasons()) for (comp in c("E", "U")) {
  test_that(sprintf("standard and custom clutch paths agree, and ratings are centred (euro %s %d)", comp, gy), {
    std <- q(sprintf("SELECT * FROM euroleague.get_player_traditional_standard_clutch(%s,NULL::int4,NULL::int4,NULL::int4)", EL_BASE),
             list(comp, gy))
    cus <- q(sprintf("SELECT * FROM euroleague.get_player_traditional_custom_clutch(%s,5,'all',300,FALSE,NULL::int4,NULL::int4,NULL::int4)",
                     EL_BASE), list(comp, gy))
    skip_if(nrow(std) == 0, sprintf("no %s %d games loaded", comp, gy))
    g <- path_gap(std, cus)
    expect_gt(g$n, 0)
    expect_lt(g$gap, 1e-9)
    cen <- function(tb, poss, mm, mt) q(sprintf("
      SELECT abs(sum(rf.value)) / sum(abs(rf.value)) AS v, abs(sum(rf.lev_value)) / sum(abs(rf.lev_value)) AS l
      FROM (SELECT t.team_id, t.player_id, sum(t.val_raw) AS v, sum(t.lev_raw) AS l,
                   sum(t.used_poss)::int4 AS u, sum(t.%s)::int4 AS p
              FROM euroleague.%s t JOIN euroleague.schedule s ON s.game_id = t.game_id
             WHERE s.competition = $1 AND s.season = $2 GROUP BY 1, 2) x
      CROSS JOIN euroleague.player_rating_constants($1::text, $2::int4, $3::int4, 'all', $4::int4) c
      CROSS JOIN LATERAL basketball_test.player_rating_finish(x.v, x.l, x.u, x.p, c.k_val, c.k_lev, c.n, c.u) rf", poss, tb),
      list(comp, gy, mm, mt))
    expect_lt(max(unlist(cen("player_traditional_by_game", "poss_on_floor", NA, NA))), 1e-9)
    expect_lt(max(unlist(cen("default_clutch_player_totals_by_game", "floor_possessions", 5L, 300L))), 1e-9)
  })
}

# A clutch window with only one bound (5 points and no time limit, or 5:00 and
# no margin) is a custom window. The constants' "standard window" test was NULL
# for it, which kept no rows and emptied every reader (2026-12-25, M5).
one_bound <- list(c(5L, NA), c(NA, 300L))
for (gy in db_test_seasons()) for (b in one_bound) {
  test_that(sprintf("constants answer a one-bound clutch window (il %d, %s/%s)", gy, b[1], b[2]), {
    k <- q("SELECT * FROM basketball_test.player_rating_constants($1::int4, $2::int4, 'all', $3::int4)",
           list(gy, b[1], b[2]))
    f <- q("SELECT * FROM basketball_test.player_rating_constants($1::int4, $2::int4, 'all', $3::int4, FALSE, TRUE)",
           list(gy, b[1], b[2]))
    expect_equal(nrow(k), 1L)
    expect_true(all(is.finite(unlist(k))))
    expect_equal(unlist(k), unlist(f), tolerance = 1e-12)
  })
}
for (gy in db_test_euro_seasons()) for (b in one_bound) {
  test_that(sprintf("constants answer a one-bound clutch window (euro E %d, %s/%s)", gy, b[1], b[2]), {
    k <- q("SELECT * FROM euroleague.player_rating_constants('E', $1::int4, $2::int4, 'all', $3::int4)",
           list(gy, b[1], b[2]))
    f <- q("SELECT * FROM euroleague.player_rating_constants('E', $1::int4, $2::int4, 'all', $3::int4, FALSE, TRUE)",
           list(gy, b[1], b[2]))
    skip_if(nrow(f) == 1L && all(is.na(unlist(f))), sprintf("no E %d games loaded", gy))
    expect_equal(nrow(k), 1L)
    expect_true(all(is.finite(unlist(k))))
    expect_equal(unlist(k), unlist(f), tolerance = 1e-12)
  })
}

# M6 (2026-12-25): the apply-time gates fed the formula zeros by hand. These
# read real rows. A player-game with no possession on the floor and no credited
# play rates 0; one with no possession but a credited play (a defensive-only
# substitute's rebound) rates its credit plus its usage term, not 0.
for (gy in db_test_seasons()) {
  test_that(sprintf("real zero-possession rows rate their own credit only (il %d)", gy), {
    z <- q("
      SELECT t.val_raw, t.used_poss, rf.value, rf.lev_value
      FROM basketball_test.player_traditional_by_game t
      CROSS JOIN basketball_test.player_rating_constants($1::int4) c
      CROSS JOIN LATERAL basketball_test.player_rating_finish(t.val_raw, t.lev_raw, t.used_poss, t.poss_on_floor,
                                                              c.k_val, c.k_lev, c.n, c.u) rf
      WHERE t.game_year = $1 AND t.poss_on_floor = 0", list(gy))
    skip_if(nrow(z) == 0, sprintf("no zero-possession rows in %d", gy))
    idle <- z$val_raw == 0 & z$used_poss == 0
    expect_true(all(z$value[idle] == 0 & z$lev_value[idle] == 0))
    expect_equal(z$value[!idle], z$val_raw[!idle] + 0.18 * z$used_poss[!idle], tolerance = 1e-9)
  })
  test_that(sprintf("a clutch window that holds no play answers without a rating (il %d)", gy), {
    # 'leading' at a margin of at most 0 cannot happen, and the margin filter
    # also applies in overtime: no row passes.
    start <- q("SELECT basketball_test.season_start_date($1::int4)::text AS d", list(gy))$d
    r <- q(sprintf("SELECT * FROM basketball_test.get_player_traditional_custom_clutch(%s)", IL_TYPES),
           list(gy, start, sprintf("%d-07-01", gy), NA, NA, NA, "all", "all", "all", NA, "net", 0L, "leading", NA, TRUE, NA, NA, NA))
    expect_true(all(is.na(r$value)) && all(is.na(r$lev_value)))
  })
}

# Free-throw trips and the bonus step (design
# docs/superpowers/specs/2026-12-26-rating-free-throw-trips-design.md): the
# foul that awards a trip is credited, toward the player fouled, with the
# trip's expected value from player_rating_play_constants; each free throw then
# only moves by its difference from that; a counted foul before the bonus adds
# c_bonus. Only for fouls with a player fouled and free throws by rostered
# shooters. Recomputed here in R from the stored constants and the trips.
rating_b <- q("SELECT ball_value FROM basketball_test.win_prob_model WHERE active")$ball_value
loose <- 156 / 1172
ft_face <- function(cl, made, t, b) {
  last <- cl %in% c("last", "and1") & t > 0
  ifelse(last, ifelse(made, 1 - 2 * b, b * (2 * loose - 1) - b), ifelse(made, 1, 0))
}
ft_rate <- function(cl, k) ifelse(cl == "first", k$p_first, ifelse(cl == "special", k$p_special,
                          ifelse(cl == "tech", k$p_tech, ifelse(cl == "and1", k$p_and1, k$p_last))))
trip_checks <- function(lg, g, k, b) {
  tr <- q("SELECT * FROM basketball_test.player_rating_trips($1::text, $2::int4)", list(lg, g))
  r <- q("SELECT action_id, team_id, player_id, kind, val, wpa FROM basketball_test.player_rating_plays($1::text, $2::int4)", list(lg, g))
  aw <- tr[tr$kind == "foul" & tr$awards_trip, ]
  one <- names(which(table(aw$trip_id) == 1))
  out <- lapply(one, function(tid) {
    f <- aw[aw$trip_id == tid, ]
    fts <- tr[tr$kind == "freeThrow" & tr$trip_id %in% as.numeric(tid), ]
    if (!nrow(fts)) return(NULL)
    p <- ft_rate(fts$ft_class, k)
    e <- p * ft_face(fts$ft_class, TRUE, fts$t, b) + (1 - p) * ft_face(fts$ft_class, FALSE, fts$t, b)
    and1 <- f$action_id != as.numeric(tid)
    want_r <- sum(e) + if (and1 && fts$t[1] > 0) 2 * b else 0
    pre <- f$counts_as_team_foul && f$team_fouls_before < 4
    drawn <- r$val[r$action_id == f$action_id & r$kind == "foul drawn"]
    # a foul can also move the state itself (it ends the transition premium
    # after a steal): the drawer check needs a foul worth nothing on its own,
    # which is a foul whose WPA is zero. An and-one's foul always is: it follows
    # its made shot, which already left the ball with the shooting team. Until
    # 2027-01-01 EuroLeague walked it after the free throw (2b too much).
    own0 <- and1 || all(abs(r$wpa[r$action_id == f$action_id & r$kind == "foul drawn"]) < 1e-12)
    ft_val <- r$val[r$action_id %in% fts$action_id & grepl("^free throw", r$kind)]
    # a trip counts only with a player fouled and every free throw by a
    # rostered shooter (each then has its own credit row); others stay as before
    data.frame(trip = tid, has_drawn = length(drawn) == 1 && length(ft_val) == nrow(fts), and1 = and1,
               drawn = if (length(drawn) == 1) drawn else NA, own0 = own0,
               want = want_r + if (pre) k$c_bonus else 0,
               ft_sum = sum(ft_val), face = sum(ft_face(fts$ft_class, fts$made, fts$t, b)), e = sum(e))
  })
  do.call(rbind, out)
}
for (lg in c("il", "euro")) {
  k <- q("SELECT * FROM basketball_test.player_rating_play_constants WHERE league = $1", list(lg))
  test_that(sprintf("a trip's foul carries its expected value, and its free throws add up to their face values (%s)", lg), {
    expect_equal(nrow(k), 1)
    n <- 0
    for (g in rating_games(lg)) {
      d <- trip_checks(lg, g, k, rating_b)
      if (is.null(d)) next
      d <- d[d$has_drawn, ]
      n <- n + sum(d$own0)
      expect_lt(max(abs(d$drawn[d$own0] - d$want[d$own0]), 0), 1e-9, label = sprintf("game %s: drawer credit minus expected value", g))
      # the free throws keep only their difference from what was expected
      expect_lt(max(abs(d$ft_sum - (d$face - d$e)), 0), 1e-9, label = sprintf("game %s: free throws minus (face - expected)", g))
    }
    expect_gt(n, 0)
  })
}

# player_rating_credits() files each credit on the row the walk names
# (source_action_id) instead of searching for it: that row must be the credited
# player's own action, of the kind the credit is for.
own_type <- c(assist = "assist", steal = "steal", block = "block", "foul drawn" = "foul-drawn")
for (lg in c("il", "euro")) {
  test_that(sprintf("each credit names the credited player's own row (%s)", lg), {
    acts <- if (lg == "il") {
      "SELECT DISTINCT id, type, player_id AS player FROM basketball_test.df_pts_poss_lineups_longer_mv WHERE game_id = $1"
    } else "SELECT id, type, player FROM euroleague.wpa_actions_v WHERE game_id = $1"
    n <- 0
    for (g in rating_games(lg)) {
      r <- q("SELECT action_id, player_id, kind, source_action_id FROM basketball_test.player_rating_plays($1::text, $2::int4)", list(lg, g))
      a <- q(acts, list(g))
      a <- a[match(r$source_action_id, a$id), ]
      partner <- r$kind %in% names(own_type)
      expect_equal(a$player, r$player_id, info = sprintf("game %s", g))
      expect_equal(a$type[partner], unname(own_type[r$kind[partner]]), info = sprintf("game %s", g))
      expect_equal(r$source_action_id[!partner], r$action_id[!partner], info = sprintf("game %s", g))
      n <- n + sum(partner)
    }
    expect_gt(n, 0)
  })
}

# The newest games are the last in the list. Until 2027-01-02 this call read
# every earlier EuroLeague game first and took over a minute; the connection's
# 30 s limit fails it if that comes back.
test_that("EuroLeague credits of the newest games do not read the whole history", {
  g <- rating_games("euro")[1:2]
  n <- q(sprintf("SELECT count(*) AS n FROM euroleague.player_rating_credits('{%s}'::bigint[])", paste(g, collapse = ",")))$n
  expect_gt(n, 0)
})

# A player fouled is paired with the foul at his own clock when one is within 3
# events (two fouls seconds apart used to send both players to the first).
test_that("a EuroLeague foul drawn goes with the foul at its own clock", {
  for (g in rating_games("euro")) {
    a <- q("SELECT id, pid, type, t FROM euroleague.wpa_actions_v WHERE game_id = $1 AND type IN ('foul', 'foul-drawn')", list(g))
    f <- a[a$type == "foul", ]
    d <- a[a$type == "foul-drawn", ]
    has <- vapply(seq_len(nrow(d)), function(i) any(abs(f$id - d$id[i]) <= 3 & f$t == d$t[i]), logical(1))
    expect_equal(f$t[match(d$pid[has], f$id)], d$t[has], info = sprintf("game %s", g))
  }
})

# The bonus step on fouls that award no trip (most bonus rows): a counted foul
# drawn before the fouling team's fifth team foul of the period (overtime
# continues Q4) credits the player fouled c_bonus. The team-foul count is taken
# here from the raw actions, not from player_rating_trips(), so a wrong count
# there fails. Read only for defensive fouls worth nothing on their own (WPA
# zero).
raw_fouls <- function(lg, g) {
  if (lg == "il") {
    q("SELECT DISTINCT d.id, d.parent_action_id AS pid, d.quarter AS per, d.parameters_type AS ptype, l.team_id AS tid
         FROM basketball_test.df_pts_poss_lineups_longer_mv d
         JOIN basketball_test.lineups_lookup l ON l.game_id = d.game_id AND l.player_id = d.player_id
        WHERE d.game_id = $1 AND d.type = 'foul'", list(g))
  } else {
    q("SELECT DISTINCT w.id, w.pid, w.per, w.ptype, r.team_id AS tid
         FROM euroleague.wpa_actions_v w
         JOIN euroleague.full_rosters r ON r.game_id = w.game_id AND r.player_id = w.player
        WHERE w.game_id = $1 AND w.type = 'foul'", list(g))
  }
}
for (lg in c("il", "euro")) {
  k <- q("SELECT * FROM basketball_test.player_rating_play_constants WHERE league = $1", list(lg))
  test_that(sprintf("a foul before the bonus credits the player fouled the bonus step (%s)", lg), {
    n <- 0
    for (g in rating_games(lg)) {
      f <- raw_fouls(lg, g)
      f <- f[!grepl("technical", f$ptype, ignore.case = TRUE), ]
      f <- f[order(f$tid, pmin(f$per, 4), ifelse(is.na(f$pid), f$id, f$pid), f$id), ]
      f$before <- ave(seq_len(nrow(f)), f$tid, pmin(f$per, 4), FUN = seq_along) - 1
      # skipped: fouls that award a trip (pinned above) and offensive fouls,
      # whose points value moves at the foul while their WPA waits for the
      # turnover filed after it
      tr <- q("SELECT action_id FROM basketball_test.player_rating_trips($1::text, $2::int4)
                WHERE kind = 'foul' AND (awards_trip OR NOT defensive)", list(lg, g))
      r <- q("SELECT action_id, kind, val, wpa FROM basketball_test.player_rating_plays($1::text, $2::int4) WHERE kind = 'foul drawn'", list(lg, g))
      d <- merge(r[abs(r$wpa) < 1e-12, ], f, by.x = "action_id", by.y = "id")
      d <- d[!d$action_id %in% tr$action_id, ]
      n <- n + nrow(d)
      want <- ifelse(d$before < 4, k$c_bonus, 0)
      expect_lt(max(abs(d$val - want), 0), 1e-9, label = sprintf("game %s: drawer credit on fouls with no trip minus the bonus step", g))
    }
    expect_gt(n, 0)
  })
}

test_that("no constants, no rating: a missing row raises an error that names the league", {
  g <- rating_games("il")[1]
  DBI::dbExecute(con, "BEGIN")
  on.exit(try(DBI::dbExecute(con, "ROLLBACK"), silent = TRUE), add = TRUE)
  DBI::dbExecute(con, "DELETE FROM basketball_test.player_rating_play_constants WHERE league = 'il'")
  msg <- tryCatch({ q("SELECT * FROM basketball_test.player_rating_plays('il', $1::int4)", list(g)); "no error" },
                  error = function(e) conditionMessage(e))
  DBI::dbExecute(con, "ROLLBACK")
  expect_match(msg, "no play constants for league il", fixed = TRUE)
})

test_that("overtime continues Q4's team-foul count (il)", {
  n <- 0
  for (g in rating_games("il")) {
    tr <- q("SELECT * FROM basketball_test.player_rating_trips('il', $1::int4) WHERE kind = 'foul' AND counts_as_team_foul", list(g))
    q4 <- tr[tr$per == 4, ]; o <- tr[tr$per > 4, ]
    n <- n + nrow(o)
    for (tm in unique(o$foul_team_id)) {
      expect_equal(min(o$team_fouls_before[o$foul_team_id == tm]), sum(q4$foul_team_id == tm), info = sprintf("game %s team %s", g, tm))
    }
  }
  skip_if(n == 0, "no counted overtime foul in the nightly scope")
})
