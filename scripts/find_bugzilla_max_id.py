#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import random
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import httpx


ProbeState = Literal["exists", "missing", "restricted", "error"]


def load_env_file(path: str = ".env") -> None:
    p = Path(path)
    if not p.exists():
        return
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if val and not (val.startswith('"') or val.startswith("'")) and " #" in val:
            val = val.split(" #", 1)[0].strip()
        if len(val) >= 2 and ((val[0] == '"' and val[-1] == '"') or (val[0] == "'" and val[-1] == "'")):
            val = val[1:-1]
        os.environ.setdefault(key, val)


def parse_int_env(name: str, default: int) -> int:
    v = os.getenv(name)
    if v is None:
        return default
    try:
        return int(v)
    except Exception:
        return default


def parse_float_env(name: str, default: float) -> float:
    v = os.getenv(name)
    if v is None:
        return default
    try:
        return float(v)
    except Exception:
        return default


@dataclass
class ProbeSummary:
    method: str
    max_id: int | None
    confidence: str
    notes: list[str]
    total_requests: int
    restricted_hits: int
    rate_limit_hits: int


class BugzillaMaxIdFinder:
    def __init__(
        self,
        base_url: str,
        user_agent: str,
        timeout_seconds: float = 20.0,
        sleep_seconds: float = 0.25,
        jitter_seconds: float = 0.15,
        max_retries: int = 5,
    ):
        self.base_url = base_url.rstrip("/")
        self.sleep_seconds = sleep_seconds
        self.jitter_seconds = jitter_seconds
        self.max_retries = max_retries
        self.total_requests = 0
        self.restricted_hits = 0
        self.rate_limit_hits = 0
        self.client = httpx.Client(
            timeout=timeout_seconds,
            headers={"User-Agent": user_agent},
        )

    def close(self) -> None:
        self.client.close()

    def _sleep_polite(self) -> None:
        time.sleep(max(0.0, self.sleep_seconds + random.uniform(0.0, self.jitter_seconds)))

    def _request_json(self, path: str, params: dict[str, Any] | None = None) -> tuple[int, dict[str, Any] | list[Any] | None]:
        url = f"{self.base_url}{path}"
        last_status = 0
        payload: dict[str, Any] | list[Any] | None = None

        for attempt in range(1, self.max_retries + 1):
            self._sleep_polite()
            resp = self.client.get(url, params=params)
            self.total_requests += 1
            last_status = resp.status_code

            try:
                payload = resp.json()
            except Exception:
                payload = None

            if resp.status_code == 429:
                self.rate_limit_hits += 1
                retry_after = resp.headers.get("Retry-After")
                wait = 2.0 * attempt
                if retry_after:
                    try:
                        wait = max(wait, float(retry_after))
                    except Exception:
                        pass
                time.sleep(min(wait, 120.0))
                continue

            if 500 <= resp.status_code < 600:
                time.sleep(min(2.0 * attempt, 30.0))
                continue

            return resp.status_code, payload

        return last_status, payload

    @staticmethod
    def _fault_texts(payload: Any) -> list[str]:
        if not isinstance(payload, dict):
            return []
        faults = payload.get("faults")
        texts: list[str] = []
        if isinstance(faults, list):
            for f in faults:
                if isinstance(f, dict):
                    for k in ("message", "faultString", "name", "type"):
                        if f.get(k):
                            texts.append(str(f[k]))
                elif f:
                    texts.append(str(f))
        return texts

    @staticmethod
    def _looks_restricted(text: str) -> bool:
        t = text.lower()
        keywords = ["unauthorized", "not authorized", "permission", "forbidden", "access denied", "login"]
        return any(k in t for k in keywords)

    @staticmethod
    def _looks_missing(text: str) -> bool:
        t = text.lower()
        keywords = ["does not exist", "not found", "unknown bug", "invalid bug"]
        return any(k in t for k in keywords)

    def probe_bug_id(self, bug_id: int) -> ProbeState:
        status, payload = self._request_json(f"/bug/{bug_id}", params={"include_fields": "id"})

        if status in (401, 403):
            self.restricted_hits += 1
            return "restricted"
        if status == 404:
            return "missing"
        if status >= 400:
            return "error"

        if isinstance(payload, dict):
            bugs = payload.get("bugs")
            if isinstance(bugs, list):
                for b in bugs:
                    if isinstance(b, dict) and str(b.get("id")) == str(bug_id):
                        return "exists"
                if len(bugs) == 0:
                    fault_texts = self._fault_texts(payload)
                    if any(self._looks_restricted(t) for t in fault_texts):
                        self.restricted_hits += 1
                        return "restricted"
                    if any(self._looks_missing(t) for t in fault_texts):
                        return "missing"
                    return "missing"

            fault_texts = self._fault_texts(payload)
            if any(self._looks_restricted(t) for t in fault_texts):
                self.restricted_hits += 1
                return "restricted"
            if any(self._looks_missing(t) for t in fault_texts):
                return "missing"

        return "error"

    def direct_desc_query_max(self) -> tuple[int | None, list[str]]:
        notes: list[str] = []
        status, payload = self._request_json(
            "/bug",
            params={
                "include_fields": "id",
                "limit": 1,
                "offset": 0,
                "order": "id",
                "sort": "DESC",
            },
        )

        if status in (401, 403):
            notes.append(f"direct query restricted ({status})")
            return None, notes

        if status >= 400:
            notes.append(f"direct query failed ({status})")
            return None, notes

        if isinstance(payload, dict):
            bugs = payload.get("bugs")
            if isinstance(bugs, list) and bugs:
                top = bugs[0]
                if isinstance(top, dict) and top.get("id") is not None:
                    try:
                        return int(top["id"]), notes
                    except Exception:
                        notes.append("direct query returned non-int id")
                        return None, notes

            notes.append("direct query returned empty bugs list")
            return None, notes

        notes.append("direct query payload is not dict")
        return None, notes

    def dense_binary_max(self, start_id: int, max_cap: int, recovery_window: int) -> ProbeSummary:
        notes: list[str] = []
        seen_restricted = False

        # 1) seed exists-like id
        seed = None
        probe = max(1, start_id)
        while probe <= max_cap:
            st = self.probe_bug_id(probe)
            if st in ("exists", "restricted"):
                seed = probe
                if st == "restricted":
                    seen_restricted = True
                break
            probe *= 2

        if seed is None:
            return ProbeSummary(
                method="dense_binary",
                max_id=None,
                confidence="failed_no_seed",
                notes=["could not find any accessible/restricted seed id up to cap"],
                total_requests=self.total_requests,
                restricted_hits=self.restricted_hits,
                rate_limit_hits=self.rate_limit_hits,
            )

        lo = seed
        hi = min(seed * 2, max_cap)

        # 2) exponential up
        while True:
            st = self.probe_bug_id(hi)
            if st == "restricted":
                seen_restricted = True
            if st in ("exists", "restricted"):
                lo = hi
                if hi >= max_cap:
                    notes.append("reached max_cap while still exists/restricted")
                    return ProbeSummary(
                        method="dense_binary",
                        max_id=hi,
                        confidence="lower_bound_only",
                        notes=notes,
                        total_requests=self.total_requests,
                        restricted_hits=self.restricted_hits,
                        rate_limit_hits=self.rate_limit_hits,
                    )
                hi = min(hi * 2, max_cap)
                continue
            break

        # 3) binary search (dense assumption)
        while lo + 1 < hi:
            mid = (lo + hi) // 2
            st = self.probe_bug_id(mid)
            if st == "restricted":
                seen_restricted = True
            if st in ("exists", "restricted"):
                lo = mid
            else:
                hi = mid

        candidate = lo

        # 4) local forward recovery for sparse gaps
        # tries to climb if there are holes near boundary
        max_seen = candidate
        upper = min(max_cap, candidate + max(0, recovery_window))
        for i in range(candidate + 1, upper + 1):
            st = self.probe_bug_id(i)
            if st == "restricted":
                seen_restricted = True
            if st in ("exists", "restricted"):
                max_seen = i

        notes.append("dense_binary assumes near-monotonic id existence; use direct_desc_query when available")
        confidence = "high" if not seen_restricted else "medium_restricted_gaps_possible"

        return ProbeSummary(
            method="dense_binary",
            max_id=max_seen,
            confidence=confidence,
            notes=notes,
            total_requests=self.total_requests,
            restricted_hits=self.restricted_hits,
            rate_limit_hits=self.rate_limit_hits,
        )

    def run(self, method: str, start_id: int, max_cap: int, recovery_window: int) -> ProbeSummary:
        notes: list[str] = []

        if method in ("auto", "direct"):
            max_id, direct_notes = self.direct_desc_query_max()
            notes.extend(direct_notes)
            if max_id is not None:
                return ProbeSummary(
                    method="direct_desc_query",
                    max_id=max_id,
                    confidence="high_visible_max",
                    notes=notes,
                    total_requests=self.total_requests,
                    restricted_hits=self.restricted_hits,
                    rate_limit_hits=self.rate_limit_hits,
                )
            if method == "direct":
                return ProbeSummary(
                    method="direct_desc_query",
                    max_id=None,
                    confidence="failed",
                    notes=notes,
                    total_requests=self.total_requests,
                    restricted_hits=self.restricted_hits,
                    rate_limit_hits=self.rate_limit_hits,
                )

        # fallback
        dense = self.dense_binary_max(start_id=start_id, max_cap=max_cap, recovery_window=recovery_window)
        dense.notes = notes + dense.notes
        return dense


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Find Bugzilla max bug_id (official REST only).")
    p.add_argument("--base-url", default=os.getenv("BUGZILLA_BASE", "https://bugs.eclipse.org/bugs/rest"))
    p.add_argument("--method", choices=["auto", "direct", "dense-binary"], default="auto")
    p.add_argument("--start-id", type=int, default=parse_int_env("PROBE_START_ID", 1))
    p.add_argument("--max-cap", type=int, default=parse_int_env("PROBE_MAX_CAP", 200_000_000))
    p.add_argument("--recovery-window", type=int, default=parse_int_env("PROBE_RECOVERY_WINDOW", 64))
    p.add_argument("--sleep-seconds", type=float, default=parse_float_env("BUGZILLA_SLEEP_SECONDS", 0.25))
    p.add_argument("--jitter-seconds", type=float, default=parse_float_env("BUGZILLA_JITTER_SECONDS", 0.15))
    p.add_argument("--timeout-seconds", type=float, default=parse_float_env("GBTD_TIMEOUT_SECONDS", 20.0))
    p.add_argument("--max-retries", type=int, default=parse_int_env("BUGZILLA_MAX_RETRIES", 5))
    p.add_argument("--user-agent", default=os.getenv("GBTD_USER_AGENT", "GBTD-MaxID-Probe/0.1 (+research)"))
    p.add_argument("--output-json", default=None, help="Optional path to write result JSON.")
    return p


def main() -> None:
    load_env_file(".env")
    args = build_parser().parse_args()

    method = args.method
    if method == "dense-binary":
        method = "dense-binary"

    finder = BugzillaMaxIdFinder(
        base_url=args.base_url,
        user_agent=args.user_agent,
        timeout_seconds=args.timeout_seconds,
        sleep_seconds=args.sleep_seconds,
        jitter_seconds=args.jitter_seconds,
        max_retries=args.max_retries,
    )

    try:
        run_method = "dense-binary" if args.method == "dense-binary" else args.method
        summary = finder.run(
            method=run_method if run_method in ("auto", "direct") else "auto",
            start_id=max(1, args.start_id),
            max_cap=max(1, args.max_cap),
            recovery_window=max(0, args.recovery_window),
        )

        result = {
            "base_url": args.base_url,
            "method": summary.method,
            "max_id": summary.max_id,
            "confidence": summary.confidence,
            "notes": summary.notes,
            "stats": {
                "total_requests": summary.total_requests,
                "restricted_hits": summary.restricted_hits,
                "rate_limit_hits": summary.rate_limit_hits,
            },
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }

        print(json.dumps(result, indent=2, ensure_ascii=False))

        if args.output_json:
            Path(args.output_json).write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    finally:
        finder.close()


if __name__ == "__main__":
    main()
