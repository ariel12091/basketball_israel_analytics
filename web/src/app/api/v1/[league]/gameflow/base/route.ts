// The Gameflow page's own read: everything but player WPA, which the page
// fetches from /gameflow/wpa after its chart is drawn. /gameflow (the API and
// the chat) serves both, merged.
import {
  handleError,
  rawQueryGuard,
  answerJson,
  answerParams,
} from "@/server/api";
import { leagueParam } from "@/server/params";
import { gameflowBaseAnswer } from "@/server/gameflowRepo";
import { logged } from "@/server/requestLog";
export const runtime = "nodejs";
export const maxDuration = 30;
async function get(
  request: Request,
  context: { params: Promise<{ league: string }> },
) {
  try {
    const url = new URL(request.url);
    rawQueryGuard(url);
    return answerJson(
      await gameflowBaseAnswer(
        leagueParam((await context.params).league),
        answerParams(url),
      ),
      url,
    );
  } catch (e) {
    return handleError(e);
  }
}

export const GET = logged("gameflow_base", get);
