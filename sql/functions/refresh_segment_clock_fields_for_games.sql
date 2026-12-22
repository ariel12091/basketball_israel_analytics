-- Rebuild canonical event/segment timing without overwriting raw source clocks.
-- Segment durations are defined by consecutive lineup-segment starts. Interior
-- annotation rows therefore cannot inflate minutes through an extreme clock.

CREATE OR REPLACE FUNCTION basketball_test.refresh_segment_clock_fields_for_games(game_ids int4[])
RETURNS bigint
LANGUAGE plpgsql
-- One pass over the plays: each segment's start and each game's end are read
-- off ordered_actions, not found by reading the table again and joining back
-- on the play id. That join is what the planner estimated at one row, and
-- what the former SET enable_nestloop = off was masking (2026-12-22: with the
-- setting, the whole table did not finish in 3 minutes).
AS $$
DECLARE
  updated_count bigint := 0;
BEGIN
  WITH action_grain AS (
    SELECT
      d.game_id,
      d.team_id,
      d.id,
      max(d.lineup_hash) AS lineup_hash,
      max(d.segment_id)::int AS segment_id,
      max(
        CASE
          WHEN d.quarter BETWEEN 1 AND 4
            AND d.end_game_seconds_remaining BETWEEN
              (4 - d.quarter) * 600 AND (5 - d.quarter) * 600
            THEN 2400 - d.end_game_seconds_remaining
          WHEN d.quarter >= 5
            AND d.end_game_seconds_remaining BETWEEN 0 AND 300
            THEN 2400 + (d.quarter - 5) * 300
              + (300 - d.end_game_seconds_remaining)
        END
      )::numeric AS event_elapsed_seconds
    FROM basketball_test.df_pts_poss_lineups_longer_mv d
    WHERE game_ids IS NULL OR d.game_id = ANY(game_ids)
    GROUP BY d.game_id, d.team_id, d.id
  ),
  action_order AS (
    SELECT
      ag.*,
      lag(ag.event_elapsed_seconds) OVER (
        PARTITION BY ag.game_id, ag.team_id
        ORDER BY ag.id
      ) AS previous_event_elapsed_seconds
    FROM action_grain ag
  ),
  ordered_actions AS (
    SELECT
      ao.*,
      max(ao.event_elapsed_seconds) OVER (
        PARTITION BY ao.game_id, ao.team_id
        ORDER BY ao.id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      )::numeric AS timeline_elapsed_seconds,
      greatest(
        coalesce(ao.previous_event_elapsed_seconds - ao.event_elapsed_seconds, 0),
        0
      )::numeric AS clock_regression_seconds,
      -- The running maximum's last value: the timeline's end for the team.
      max(ao.event_elapsed_seconds) OVER (
        PARTITION BY ao.game_id, ao.team_id
      )::numeric AS game_end_elapsed_seconds
    FROM action_order ao
  ),
  -- A segment starts at its first play. The timeline never decreases and is
  -- NULL only before a team's first timed play, so its value at that play is
  -- the segment's smallest, or NULL when that play has no time yet.
  segment_starts AS (
    SELECT
      oa.game_id,
      oa.team_id,
      oa.lineup_hash,
      oa.segment_id,
      min(oa.id)::bigint AS segment_start_id,
      CASE
        WHEN min(oa.id) = min(oa.id) FILTER (WHERE oa.timeline_elapsed_seconds IS NOT NULL)
          THEN min(oa.timeline_elapsed_seconds)
      END AS segment_start_elapsed_seconds,
      max(oa.game_end_elapsed_seconds) AS game_end_elapsed_seconds
    FROM ordered_actions oa
    WHERE oa.lineup_hash IS NOT NULL
      AND oa.segment_id IS NOT NULL
    GROUP BY oa.game_id, oa.team_id, oa.lineup_hash, oa.segment_id
  ),
  segment_order AS (
    SELECT
      ss.*,
      lead(ss.segment_start_elapsed_seconds) OVER (
        PARTITION BY ss.game_id, ss.team_id
        ORDER BY ss.segment_start_id, ss.segment_id
      ) AS next_segment_start_elapsed_seconds
    FROM segment_starts ss
  ),
  segment_durations AS (
    SELECT
      so.game_id,
      so.team_id,
      so.lineup_hash,
      so.segment_id,
      so.segment_start_elapsed_seconds,
      coalesce(
        so.next_segment_start_elapsed_seconds,
        so.game_end_elapsed_seconds
      )::numeric AS segment_end_elapsed_seconds,
      greatest(
        coalesce(
          so.next_segment_start_elapsed_seconds,
          so.game_end_elapsed_seconds
        ) - so.segment_start_elapsed_seconds,
        0
      )::numeric AS segment_seconds
    FROM segment_order so
  )
  UPDATE basketball_test.df_pts_poss_lineups_longer_mv d
  SET
    event_elapsed_seconds = oa.event_elapsed_seconds,
    clock_regression_seconds = oa.clock_regression_seconds,
    segment_start_elapsed_seconds = sd.segment_start_elapsed_seconds,
    segment_end_elapsed_seconds = sd.segment_end_elapsed_seconds,
    segment_seconds = sd.segment_seconds
  FROM ordered_actions oa
  JOIN segment_durations sd
    ON sd.game_id = oa.game_id
   AND sd.team_id = oa.team_id
   AND sd.lineup_hash = oa.lineup_hash
   AND sd.segment_id = oa.segment_id
  WHERE d.game_id = oa.game_id
    AND d.team_id = oa.team_id
    AND d.id = oa.id
    AND d.lineup_hash = oa.lineup_hash
    AND d.segment_id = oa.segment_id
    AND (game_ids IS NULL OR d.game_id = ANY(game_ids));

  GET DIAGNOSTICS updated_count = ROW_COUNT;
  RETURN updated_count;
END;
$$;
