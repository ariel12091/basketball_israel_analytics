# Builds the A/C test query from the LIVE player_wpa_plays body (migration file),
# by exact-string edits only. Output: pir/plays.sql ($1 = game id, Israeli league).
src <- readLines("sql/migrations/2026-12-10_player_wpa.sql", warn = FALSE)
st <- grep("^CREATE OR REPLACE FUNCTION basketball_test.player_wpa_plays", src)
b0 <- which(src == "AS $function$" & seq_along(src) > st)[1]
b1 <- which(src == "$function$;" & seq_along(src) > b0)[1]
q <- paste(src[(b0 + 1):(b1 - 1)], collapse = "\n")

rep1 <- function(q, old, new) {
  n <- lengths(regmatches(q, gregexpr(old, q, fixed = TRUE)))
  if (n != 1) stop("expected 1 match, got ", n, " for: ", substr(old, 1, 60))
  sub(old, new, q, fixed = TRUE)
}
repall <- function(q, old, new) gsub(old, new, q, fixed = TRUE)

q <- repall(q, "p_game_id", "$1::int")
q <- repall(q, "p_league", "'il'")
SB <- as.numeric(Sys.getenv("STEAL_BONUS", "0"))   # extra ball value after a steal, points

# 0. steal correction: a turnover with a steal leaves the stealing team a ball
#    worth SB more, until the next play.
q <- rep1(q,
"           CASE p.type WHEN 'turnover' THEN ps.player WHEN 'shot' THEN pb.player WHEN 'foul' THEN pd.player END AS partner,",
paste0("           CASE p.type WHEN 'turnover' THEN ps.player WHEN 'shot' THEN pb.player WHEN 'foul' THEN pd.player END AS partner,
           CASE WHEN p.type = 'turnover' AND ps.player IS NOT NULL THEN ", SB, "::double precision ELSE 0 END AS steal_bonus,"))
q <- rep1(q,
"           lag(e.t) OVER (PARTITION BY e.per ORDER BY e.seq) AS t_prev,",
"           lag(e.t) OVER (PARTITION BY e.per ORDER BY e.seq) AS t_prev,
           coalesce(lag(e.steal_bonus) OVER (PARTITION BY e.per ORDER BY e.seq), 0) AS bonus_before,")

# 1. points value of each state (margin + b x ball; loose ball mixed by the
#    rebound rate; no ball at a period end) and the leverage dWP/dmargin before.
q <- rep1(q,
"           CASE WHEN s.k_last = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.t_end, g.mu) END AS v_end
      FROM st s CROSS JOIN model md CROSS JOIN game g",
"           CASE WHEN s.k_last = 1 THEN basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.t_end, g.mu) END AS v_end,
           CASE WHEN s.t <= 0 THEN s.margin_before
                ELSE s.margin_before + (md.m).ball_value * s.ball_before * CASE WHEN s.loose_before IS NULL THEN 1 ELSE 2 * s.loose_before - 1 END
                     + CASE WHEN s.loose_before IS NULL THEN s.bonus_before * s.ball_before ELSE 0 END END AS p_before,
           CASE WHEN s.t <= 0 THEN s.margin_after
                ELSE s.margin_after + (md.m).ball_value * s.ball_after * CASE WHEN s.loose_after IS NULL THEN 1 ELSE 2 * s.loose_after - 1 END
                     + CASE WHEN s.loose_after IS NULL THEN s.steal_bonus * s.ball_after ELSE 0 END END AS p_after,
           CASE WHEN s.t <= 0 THEN 0 ELSE
             exp(-0.5 * power((s.margin_before + (md.m).ball_value * s.ball_before * CASE WHEN s.loose_before IS NULL THEN 1 ELSE 2 * s.loose_before - 1 END + g.mu * s.t / 2400)
                              / ((md.m).sigma * sqrt((s.t + (md.m).c_seconds) / 2400)), 2))
             / sqrt(2 * pi()) / ((md.m).sigma * sqrt((s.t + (md.m).c_seconds) / 2400)) END AS lev
      FROM st s CROSS JOIN model md CROSS JOIN game g")

# 2. keep a play when either value moves (WP saturates in blowouts)
q <- rep1(q,
"SELECT v.*, v.v_after - v.v_before AS d FROM v WHERE abs(v.v_after - v.v_before) >= 1e-12",
"SELECT v.*, v.v_after - v.v_before AS d, v.p_after - v.p_before AS dp FROM v
     WHERE abs(v.v_after - v.v_before) >= 1e-12 OR abs(v.p_after - v.p_before) >= 1e-12")

# 3. every credit carries its points share and the play's leverage
q <- rep1(q, "s.side * u.d AS wpa\n", "s.side * u.d AS wpa, NULL::double precision AS pts, NULL::double precision AS lev\n")
q <- rep1(q, "s.actor_side * s.d * (1 - s.assist_share)\n", "s.actor_side * s.d * (1 - s.assist_share), s.actor_side * s.dp * (1 - s.assist_share), s.lev\n")
q <- rep1(q, "s.actor_side * s.d * s.assist_share\n", "s.actor_side * s.d * s.assist_share, s.actor_side * s.dp * s.assist_share, s.lev\n")
q <- rep1(q, "s.partner_kind, -s.actor_side * s.d\n", "s.partner_kind, -s.actor_side * s.d, -s.actor_side * s.dp, s.lev\n")
q <- rep1(q, "-s.actor_side * s.d / 5\n", "-s.actor_side * s.d / 5, -s.actor_side * s.dp / 5, s.lev\n")
q <- rep1(q, "'opponent ' || s.kind, -s.actor_side * s.d\n", "'opponent ' || s.kind, -s.actor_side * s.d, -s.actor_side * s.dp, s.lev\n")
q <- rep1(q, "c.player, c.line, c.kind, c.wpa\n", "c.player, c.line, c.kind, c.wpa, c.pts, c.lev\n")

# 4. (STEAL_WPA=1) the steal bonus also enters the win-chance state: after a steal
#    the held ball is worth SB more points of margin, until the next play.
SW <- Sys.getenv("STEAL_WPA") == "1"
if (SW) {
  bb <- "(s.margin_before + CASE WHEN s.loose_before IS NULL AND s.t > 0 THEN s.bonus_before * s.ball_before ELSE 0 END)"
  q <- rep1(q, "basketball_test.wpa_state_value(md.m, s.margin_before, s.ball_before, s.loose_before, s.t, g.mu) AS v_before,",
               paste0("basketball_test.wpa_state_value(md.m, ", bb, ", s.ball_before, s.loose_before, s.t, g.mu) AS v_before,"))
  q <- rep1(q, "basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.t, g.mu) AS v_after,",
               "basketball_test.wpa_state_value(md.m, s.margin_after + CASE WHEN s.loose_after IS NULL AND s.t > 0 THEN s.steal_bonus * s.ball_after ELSE 0 END, s.ball_after, s.loose_after, s.t, g.mu) AS v_after,")
  q <- rep1(q, "basketball_test.wpa_state_value(md.m, s.margin_before, s.ball_before, s.loose_before, s.t_prev, g.mu) END AS v_before_at_prev,",
               "basketball_test.wpa_state_value(md.m, s.margin_before + CASE WHEN s.loose_before IS NULL AND s.t_prev > 0 THEN s.bonus_before * s.ball_before ELSE 0 END, s.ball_before, s.loose_before, s.t_prev, g.mu) END AS v_before_at_prev,")
  q <- rep1(q, "basketball_test.wpa_state_value(md.m, s.margin_after, s.ball_after, s.loose_after, s.t_end, g.mu) END AS v_end,",
               "basketball_test.wpa_state_value(md.m, s.margin_after + CASE WHEN s.loose_after IS NULL AND s.t_end > 0 THEN s.steal_bonus * s.ball_after ELSE 0 END, s.ball_after, s.loose_after, s.t_end, g.mu) END AS v_end,")
}
writeLines(q, file.path("C:/Users/ariel/AppData/Local/Temp/claude/s/538611230897/scratchpad/pir", if (SW) "plays_steal_wpa.sql" else if (SB == 0) "plays.sql" else "plays_steal.sql"))
cat("ok\n")
