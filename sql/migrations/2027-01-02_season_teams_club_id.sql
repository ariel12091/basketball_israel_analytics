-- season_teams.club_id: the same club across seasons.
--
-- team_id names a club only within a season. 2024-25 came from a different id
-- space than the seasons after it, and the numbers are reused: 9 is Bnei
-- Herzliya in 2024-25 and Ness Ziona from 2025-26. Since 2025-26 the
-- provider's id has stayed with the club, so those rows leave club_id NULL
-- and the club is team_id; readers use COALESCE(club_id, team_id).
-- Clubs that have not played since 2024-25 get 2025000 + their old id, which
-- no later team_id can equal.
ALTER TABLE basketball_test.season_teams ADD COLUMN IF NOT EXISTS club_id integer;

COMMENT ON COLUMN basketball_test.season_teams.club_id IS
  'The club across seasons, where team_id is not it (2024-25 only). Read COALESCE(club_id, team_id).';

UPDATE basketball_test.season_teams t
SET club_id = m.club_id
FROM (VALUES
  (2, 2),            -- Maccabi Tel Aviv
  (3, 3),            -- Hapoel Tel Aviv
  (4, 4),            -- Hapoel Jerusalem
  (7, 5),            -- Hapoel Holon
  (8, 15),           -- Elitzur Netanya
  (9, 6),            -- Bnei Herzliya
  (11, 2025011),     -- Gilboa/Galil
  (13, 9),           -- Ness Ziona
  (24, 12),          -- Kiryat Ata
  (28, 2025028),     -- Hapoel Afula
  (30, 7),           -- Maccabi Ramat Gan
  (44, 10),          -- Hapoel Galil Elion
  (173, 11),         -- Beer Sheva
  (246, 2025246)     -- Hapoel Haifa
) AS m(team_id, club_id)
WHERE t.game_year = 2025 AND t.team_id = m.team_id;
