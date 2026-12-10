import {
  handleError,
  rawQueryGuard,
  answerJson,
  answerParams,
} from "@/server/api";
import { leagueParam } from "@/server/params";
import { playerPageAnswer } from "@/server/playerPageRepo";
import { logged } from "@/server/requestLog";
export const runtime = "nodejs";
export const maxDuration = 30;
async function get(
  request: Request,
  context: { params: Promise<{ league: string; person: string }> },
) {
  try {
    const url = new URL(request.url);
    rawQueryGuard(url);
    const params = await context.params;
    const league = leagueParam(params.league),
      search = answerParams(url);
    return answerJson(
      await playerPageAnswer(league, params.person, search),
      url,
    );
  } catch (e) {
    return handleError(e);
  }
}

export const GET = logged("player", get);
