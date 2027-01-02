"use client";
// "Find a player": an input with an inline listbox under it (ARIA combobox,
// no pop-up). The season's list is fetched once per season and data version
// and matched in the browser (rules/playerPerson.ts matchPlayers). Choosing
// a name opens that player's page.
import { useEffect, useId, useRef, useState } from "react";
import { useRouter } from "next/navigation";
import type { League } from "@/rules/gameLogs";
import { matchPlayers, type SearchEntry } from "@/rules/playerPerson";
import { playerPagePath, type Query } from "@/lib/tabQuery";
import { withVersion } from "@/lib/dataVersion";
import { NameImage } from "./NameImage";

const lists = new Map<string, Promise<SearchEntry[]>>();
function loadList(league: League, season: string): Promise<SearchEntry[]> {
  const url = withVersion(
    `/api/v1/${league}/player-search?season=${encodeURIComponent(season)}`,
  );
  let hit = lists.get(url);
  if (!hit) {
    hit = fetch(url).then(async (r) => {
      if (!r.ok) throw new Error("Unable to load players");
      return ((await r.json()) as { players: SearchEntry[] }).players;
    });
    // A failed load is retried on the next focus.
    hit.catch(() => lists.delete(url));
    lists.set(url, hit);
  }
  return hit;
}

export default function PlayerSearch({
  league,
  season,
  query = {},
}: {
  league: League;
  season: string;
  /** The page's query, carried to the player's page (season scoped to `season`). */
  query?: Query;
}) {
  const router = useRouter(),
    id = useId(),
    [text, setText] = useState(""),
    [open, setOpen] = useState(false),
    [active, setActive] = useState(0),
    [list, setList] = useState<SearchEntry[]>([]),
    [failed, setFailed] = useState(false);
  // The league/season this search answers for now; a list that arrives
  // after a switch is dropped (callers also key the search by season).
  const live = useRef("");
  useEffect(() => {
    live.current = `${league}/${season}`;
    return () => {
      live.current = "";
    };
  }, [league, season]);
  const found = open ? matchPlayers(list, text) : [];
  const go = (e: SearchEntry) => {
    setOpen(false);
    setText("");
    router.push(playerPagePath(league, e.slug, query, season));
  };
  const load = () => {
    setFailed(false);
    const at = `${league}/${season}`;
    loadList(league, season).then(
      (l) => {
        if (live.current === at) setList(l);
      },
      () => {
        if (live.current === at) setFailed(true);
      },
    );
  };
  const listId = `${id}-list`;
  return (
    <div className="ibpl-psearch">
      <label className="ibpl-sr-only" htmlFor={`${id}-input`}>
        Find a player
      </label>
      <input
        id={`${id}-input`}
        className="form-control ibpl-psearch-input"
        type="search"
        role="combobox"
        autoComplete="off"
        aria-autocomplete="list"
        aria-expanded={found.length > 0}
        aria-controls={listId}
        aria-activedescendant={found.length ? `${id}-${active}` : undefined}
        placeholder="Find a player, in English or Hebrew"
        value={text}
        onFocus={load}
        onChange={(e) => {
          setText(e.target.value);
          setOpen(true);
          setActive(0);
        }}
        onBlur={() => setOpen(false)}
        onKeyDown={(e) => {
          if (e.key === "ArrowDown" || e.key === "ArrowUp") {
            if (!found.length) return;
            e.preventDefault();
            const n = found.length;
            setActive((a) => (a + (e.key === "ArrowDown" ? 1 : n - 1)) % n);
          } else if (e.key === "Enter") {
            if (!found.length) return;
            e.preventDefault();
            go(found[Math.min(active, found.length - 1)]);
          } else if (e.key === "Escape") {
            e.preventDefault();
            setText("");
            setOpen(false);
          }
        }}
      />
      {failed && (
        <p className="ibpl-psearch-note" role="status">
          Players could not be loaded.{" "}
          <button type="button" className="ibpl-link-btn" onClick={load}>
            Retry
          </button>
        </p>
      )}
      <ul
        id={listId}
        role="listbox"
        aria-label="Players"
        className="ibpl-psearch-list"
        hidden={found.length === 0}
      >
        {found.map((e, i) => (
          <li
            key={`${e.slug}:${e.team}`}
            id={`${id}-${i}`}
            role="option"
            aria-selected={i === active}
            className={i === active ? "is-active" : undefined}
            // mousedown, before the input's blur closes the list.
            onMouseDown={(ev) => {
              ev.preventDefault();
              go(e);
            }}
            onMouseEnter={() => setActive(i)}
          >
            <NameImage src={e.logo} kind="logo" />
            <span className="ibpl-psearch-name">{e.name}</span>
            {e.nameHe && (
              <span className="ibpl-psearch-he" lang="he" dir="rtl">
                {e.nameHe}
              </span>
            )}
            <span className="ibpl-psearch-team">{e.team}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}
