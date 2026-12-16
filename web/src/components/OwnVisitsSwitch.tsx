"use client";
import { useState, useSyncExternalStore } from "react";
import { ownVisitsOff, setOwnVisitsOff } from "@/lib/ownVisits";

const CHANGED = "ibpl-notrack";
function subscribe(notify: () => void) {
  window.addEventListener("storage", notify);
  window.addEventListener(CHANGED, notify);
  return () => {
    window.removeEventListener("storage", notify);
    window.removeEventListener(CHANGED, notify);
  };
}

export default function OwnVisitsSwitch() {
  // null until the browser's choice is read (the page itself is static).
  const off = useSyncExternalStore<boolean | null>(subscribe, ownVisitsOff, () => null);
  const [failed, setFailed] = useState(false);
  return (
    <>
      <p role="status">
        {off == null ? "Checking…" : `Visits from this browser are ${off ? "not counted" : "counted"}.`}
      </p>
      <button
        type="button"
        className="ibpl-gameflow-back"
        disabled={off == null}
        onClick={() => {
          setFailed(!setOwnVisitsOff(!off));
          window.dispatchEvent(new Event(CHANGED));
        }}
      >
        {off ? "Count my visits again" : "Stop counting my visits"}
      </button>
      {failed && <p role="alert">This browser is blocking storage, so the choice was not saved.</p>}
    </>
  );
}
