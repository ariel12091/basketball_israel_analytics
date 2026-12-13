import {
  handleError,
  rawQueryGuard,
  answerJson,
  answerParams,
} from "@/server/api";
import { leagueParam } from "@/server/params";
import { ParamError } from "@/server/paramError";
import { playerSearchAnswer } from "@/server/playerSearchRepo";
import { logged } from "@/server/requestLog";
export const runtime = "nodejs";
export const maxDuration = 30;
/** GET /api/v1/{league}/player-search?season=: the people the search box
 * offers for the season (slug, names, team, logo). */
async function get(
  request: Request,
  context: { params: Promise<{ league: string }> },
) {
  try {
    const url = new URL(request.url);
    rawQueryGuard(url);
    const league = leagueParam((await context.params).league),
      season = Number(answerParams(url).get("season"));
    if (!Number.isInteger(season) || season < 2000 || season > 2100)
      throw new ParamError("season", "season must be a year");
    return answerJson(await playerSearchAnswer(league, season), url);
  } catch (e) {
    return handleError(e);
  }
}

export const GET = logged("player-search", get);
