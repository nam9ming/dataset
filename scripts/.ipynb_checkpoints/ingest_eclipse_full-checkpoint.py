#!/usr/bin/env python3
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.types.json import Jsonb

from gbtd_infra.config import AppConfig


DEFAULT_CLOSED_STATUSES = [
    "RESOLVED",
    "VERIFIED",
    "CLOSED",
    "FIXED",
    "WONTFIX",
    "DUPLICATE",
    "INVALID",
    "NOTABUG",
    "BYDESIGN",
]
DEFAULT_OPEN_STATUSES = [
    "UNCONFIRMED",
    "NEW",
    "ASSIGNED",
    "REOPENED",
    "NEEDSINFO",
]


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


def to_dt(v: Any) -> datetime | None:
    if not v:
        return None
    if isinstance(v, datetime):
        return v
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except Exception:
        return None


def extract_actor(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, str):
        s = v.strip()
        return s or None
    if isinstance(v, dict):
        for k in ("name", "real_name", "email", "login", "username"):
            if v.get(k):
                s = str(v[k]).strip()
                if s:
                    return s
    s = str(v).strip()
    return s or None


def extract_comment_author(c: dict[str, Any]) -> str | None:
    for k in ("creator", "author", "who", "user"):
        if c.get(k):
            return extract_actor(c.get(k))
    return None


def extract_comment_text(c: dict[str, Any]) -> str | None:
    for k in ("text", "body", "comment"):
        if k in c and c[k] is not None:
            return str(c[k])
    return None


def decode_data_b64(s: Any) -> tuple[bytes | None, str | None, bool]:
    if not s or not isinstance(s, str):
        return None, None, True
    try:
        b = base64.b64decode(s)
        return b, hashlib.sha256(b).hexdigest(), False
    except Exception:
        return None, None, True


def payload_sha256(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class BugzillaCollector:
    def __init__(
        self,
        db_url: str,
        base_url: str,
        user_agent: str,
        timeout_seconds: float,
        sleep_seconds: float,
        jitter_seconds: float,
        max_retries: int,
        resume_key: str,
        mode: str,
        page_size: int,
    ):
        self.db_url = db_url.replace("postgresql+psycopg://", "postgresql://", 1)
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.sleep_seconds = sleep_seconds
        self.jitter_seconds = jitter_seconds
        self.max_retries = max_retries
        self.resume_key = resume_key
        self.mode = mode
        self.page_size = max(1, min(int(page_size), 200))

        self.http = httpx.Client(
            timeout=self.timeout_seconds,
            headers={"User-Agent": user_agent},
        )
        self.conn = psycopg.connect(self.db_url)

        self.total_requests = 0
        self.total_ingested = 0
        self.total_skipped = 0

        self.all_statuses = self._load_all_statuses()

    def close(self) -> None:
        self.http.close()
        self.conn.close()

    def _sleep_polite(self) -> None:
        time.sleep(max(0.0, self.sleep_seconds + random.uniform(0.0, self.jitter_seconds)))

    def request_json(self, path: str, params: dict[str, Any] | None = None) -> tuple[int, Any, dict[str, str]]:
        url = f"{self.base_url}{path}"
        last_status = 0
        last_payload: Any = None
        last_headers: dict[str, str] = {}

        for attempt in range(1, self.max_retries + 1):
            self._sleep_polite()
            try:
                resp = self.http.get(url, params=params)
            except httpx.RequestError:
                time.sleep(min(2.0 * attempt, 30.0))
                continue

            self.total_requests += 1
            last_status = resp.status_code
            last_headers = dict(resp.headers)

            try:
                last_payload = resp.json()
            except Exception:
                last_payload = None

            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                wait = min(2.0 * attempt, 120.0)
                if retry_after:
                    try:
                        wait = max(wait, float(retry_after))
                    except Exception:
                        pass
                time.sleep(wait)
                continue

            if 500 <= resp.status_code < 600:
                time.sleep(min(2.0 * attempt, 30.0))
                continue

            return resp.status_code, last_payload, last_headers

        return last_status, last_payload, last_headers

    def _load_all_statuses(self) -> list[str]:
        status, payload, _ = self.request_json("/configuration")
        if status < 400 and isinstance(payload, dict):
            bug_status = payload.get("bug_status")
            names: list[str] = []
            if isinstance(bug_status, list):
                for s in bug_status:
                    if isinstance(s, dict):
                        name = s.get("name")
                        if name:
                            names.append(str(name))
                    elif s:
                        names.append(str(s))
            if names:
                return sorted(set(names))
        return sorted(set(DEFAULT_CLOSED_STATUSES + DEFAULT_OPEN_STATUSES))

    def ensure_state_table(self) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS eclipse_run_state (
                    state_key TEXT PRIMARY KEY,
                    state_json JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
        self.conn.commit()

    def _state_key(self, product: str) -> str:
        return f"{self.resume_key}::product::{product}"

    def get_product_offset(self, product: str) -> int:
        key = self._state_key(product)
        with self.conn.cursor() as cur:
            cur.execute("SELECT state_json FROM eclipse_run_state WHERE state_key = %s", (key,))
            row = cur.fetchone()
            if not row:
                return 0
            obj = row[0]
            if isinstance(obj, dict):
                try:
                    return int(obj.get("offset", 0))
                except Exception:
                    return 0
            return 0

    def set_product_offset(self, product: str, offset: int, done: bool = False) -> None:
        key = self._state_key(product)
        state_json = {
            "offset": int(offset),
            "done": bool(done),
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO eclipse_run_state(state_key, state_json, updated_at)
                VALUES (%s, %s, now())
                ON CONFLICT (state_key) DO UPDATE
                SET state_json = EXCLUDED.state_json, updated_at = now()
                """,
                (key, Jsonb(state_json)),
            )
        self.conn.commit()

    @staticmethod
    def _extract_product_names(payload: Any) -> list[str]:
        out: list[str] = []
        if not isinstance(payload, dict):
            return out
        products = payload.get("products")
        if not isinstance(products, list):
            return out
        for p in products:
            if isinstance(p, dict):
                name = p.get("name") or p.get("id")
                if name:
                    out.append(str(name))
        return out

    def list_products(self, products_override: list[str] | None = None) -> list[str]:
        if products_override:
            return sorted(set([p.strip() for p in products_override if p.strip()]))

        names: list[str] = []

        # primary attempts
        for params in ({"include_fields": "name,id"}, None):
            status, payload, _ = self.request_json("/product", params=params)
            if status < 400:
                names.extend(self._extract_product_names(payload))
                if names:
                    return sorted(set(names))

        # fallback 1: selectable/accesssible/enterable -> ids
        product_ids: list[int] = []
        for path in ("/product_selectable", "/product_accessible", "/product_enterable"):
            status, payload, _ = self.request_json(path)
            if status >= 400 or not isinstance(payload, dict):
                continue
            ids = payload.get("ids")
            if isinstance(ids, list):
                for x in ids:
                    try:
                        product_ids.append(int(x))
                    except Exception:
                        pass

        product_ids = sorted(set(product_ids))
        if product_ids:
            for pid in product_ids:
                # try /product/{id}
                status, payload, _ = self.request_json(f"/product/{pid}", params={"include_fields": "name,id"})
                if status < 400:
                    names.extend(self._extract_product_names(payload))
                    continue

                # try /product?ids=pid
                status, payload, _ = self.request_json("/product", params={"ids": str(pid), "include_fields": "name,id"})
                if status < 400:
                    names.extend(self._extract_product_names(payload))

            names = sorted(set(names))
            if names:
                return names

        raise RuntimeError("failed to list products: /product and fallback endpoints all failed")

    def insert_raw(self, cur, bug_id: int, endpoint: str, payload: Any) -> None:
        cur.execute(
            """
            INSERT INTO eclipse_raw (bug_id, api_endpoint, payload_sha256, raw_payload, fetched_at)
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (bug_id, api_endpoint, payload_sha256) DO NOTHING
            """,
            (bug_id, endpoint, payload_sha256(payload), Jsonb(payload)),
        )

    def upsert_skiplog(self, cur, bug_id: int, reason: str, http_status: int | None) -> None:
        cur.execute(
            """
            INSERT INTO eclipse_skiplog (bug_id, reason, http_status, last_seen)
            VALUES (%s, %s, %s, now())
            ON CONFLICT (bug_id) DO UPDATE
            SET reason = EXCLUDED.reason,
                http_status = EXCLUDED.http_status,
                last_seen = now()
            """,
            (bug_id, reason, http_status),
        )

    def upsert_base(self, cur, bug_id: int, b: dict[str, Any]) -> None:
        status_raw = b.get("status")
        resolution_raw = b.get("resolution")
        is_open = b.get("is_open")
        if is_open is None:
            is_open = str(status_raw).upper() not in {"RESOLVED", "VERIFIED", "CLOSED"}

        creator_detail = b.get("creator_detail") if isinstance(b.get("creator_detail"), dict) else {}
        assignee_detail = b.get("assigned_to_detail") if isinstance(b.get("assigned_to_detail"), dict) else {}

        cur.execute(
            """
            INSERT INTO eclipse_base (
                bug_id, status, resolution, product, component, version, priority, severity,
                reporter, assigned_to, creation_time, last_change_time, is_open, extra_json, last_ingested_at,
                creator_id, creator_email, creator_real_name, assignee_id, assignee_email, assignee_real_name
            )
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now(),%s,%s,%s,%s,%s,%s)
            ON CONFLICT (bug_id) DO UPDATE SET
                status = EXCLUDED.status,
                resolution = EXCLUDED.resolution,
                product = EXCLUDED.product,
                component = EXCLUDED.component,
                version = EXCLUDED.version,
                priority = EXCLUDED.priority,
                severity = EXCLUDED.severity,
                reporter = EXCLUDED.reporter,
                assigned_to = EXCLUDED.assigned_to,
                creation_time = EXCLUDED.creation_time,
                last_change_time = EXCLUDED.last_change_time,
                is_open = EXCLUDED.is_open,
                extra_json = EXCLUDED.extra_json,
                last_ingested_at = now(),
                creator_id = EXCLUDED.creator_id,
                creator_email = EXCLUDED.creator_email,
                creator_real_name = EXCLUDED.creator_real_name,
                assignee_id = EXCLUDED.assignee_id,
                assignee_email = EXCLUDED.assignee_email,
                assignee_real_name = EXCLUDED.assignee_real_name
            """,
            (
                bug_id,
                b.get("status"),
                b.get("resolution"),
                b.get("product"),
                b.get("component"),
                b.get("version"),
                b.get("priority"),
                b.get("severity"),
                extract_actor(b.get("creator")),
                extract_actor(b.get("assigned_to")),
                to_dt(b.get("creation_time")),
                to_dt(b.get("last_change_time")),
                bool(is_open),
                Jsonb(b),
                creator_detail.get("id"),
                creator_detail.get("email"),
                creator_detail.get("real_name"),
                assignee_detail.get("id"),
                assignee_detail.get("email"),
                assignee_detail.get("real_name"),
            ),
        )

    def upsert_desc(self, cur, bug_id: int, title: str | None, description: str | None, extra_json: dict[str, Any]) -> None:
        cur.execute(
            """
            INSERT INTO eclipse_desc (bug_id, title, description, extra_json, last_ingested_at)
            VALUES (%s,%s,%s,%s,now())
            ON CONFLICT (bug_id) DO UPDATE SET
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                extra_json = EXCLUDED.extra_json,
                last_ingested_at = now()
            """,
            (bug_id, title, description, Jsonb(extra_json)),
        )

    def upsert_comment(self, cur, bug_id: int, c: dict[str, Any]) -> None:
        cid = c.get("id")
        if cid is None:
            return
        try:
            cid_int = int(cid)
        except Exception:
            return

        cur.execute(
            """
            INSERT INTO eclipse_cmt
            (bug_id, comment_id, author, body, creation_time, is_private, extra_json)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (bug_id, comment_id) DO UPDATE SET
                author = EXCLUDED.author,
                body = EXCLUDED.body,
                creation_time = EXCLUDED.creation_time,
                is_private = EXCLUDED.is_private,
                extra_json = EXCLUDED.extra_json
            """,
            (
                bug_id,
                cid_int,
                extract_comment_author(c),
                extract_comment_text(c),
                to_dt(c.get("time") or c.get("creation_time") or c.get("created_at")),
                bool(c.get("is_private", False)),
                Jsonb(c),
            ),
        )

    def insert_hist(self, cur, bug_id: int, history_payload: dict[str, Any]) -> None:
        bugs = history_payload.get("bugs", [])
        if not isinstance(bugs, list):
            return
        for hb in bugs:
            if not isinstance(hb, dict):
                continue
            for h in hb.get("history", []):
                if not isinstance(h, dict):
                    continue
                who = extract_actor(h.get("who"))
                when_time = to_dt(h.get("when"))
                changes = h.get("changes", [])
                if not isinstance(changes, list):
                    continue
                for ch in changes:
                    if not isinstance(ch, dict):
                        continue
                    cur.execute(
                        """
                        INSERT INTO eclipse_hist
                        (bug_id, who, when_time, field_name, removed_val, added_val, attachment_id, extra_json)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT DO NOTHING
                        """,
                        (
                            bug_id,
                            who,
                            when_time,
                            ch.get("field_name"),
                            ch.get("removed"),
                            ch.get("added"),
                            ch.get("attachment_id"),
                            Jsonb(ch),
                        ),
                    )

    def upsert_attach(self, cur, bug_id: int, aid: int, a: dict[str, Any], data_bytes: bytes | None, data_sha: str | None, is_truncated: bool) -> None:
        cur.execute(
            """
            INSERT INTO eclipse_attach
            (bug_id, attachment_id, file_name, content_type, size_bytes, data, data_sha256,
             is_patch, is_truncated, extra_json)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (bug_id, attachment_id) DO UPDATE SET
                file_name = EXCLUDED.file_name,
                content_type = EXCLUDED.content_type,
                size_bytes = EXCLUDED.size_bytes,
                data = EXCLUDED.data,
                data_sha256 = EXCLUDED.data_sha256,
                is_patch = EXCLUDED.is_patch,
                is_truncated = EXCLUDED.is_truncated,
                extra_json = EXCLUDED.extra_json
            """,
            (
                bug_id,
                aid,
                a.get("file_name") or a.get("summary"),
                a.get("content_type"),
                a.get("size"),
                data_bytes,
                data_sha,
                bool(a.get("is_patch", False)),
                bool(is_truncated),
                Jsonb(a),
            ),
        )

    def list_bug_ids_page(self, product: str, offset: int) -> list[int]:
        params: dict[str, Any] = {
            "product": product,
            "include_fields": "id",
            "limit": self.page_size,
            "offset": max(0, int(offset)),
            "order": "id",
            "sort": "ASC",
        }

        if self.mode == "closed":
            params["bug_status"] = DEFAULT_CLOSED_STATUSES
        elif self.mode == "all":
            params["bug_status"] = self.all_statuses

        status, payload, _ = self.request_json("/bug", params=params)
        if status >= 400 or not isinstance(payload, dict):
            return []

        bugs = payload.get("bugs")
        if not isinstance(bugs, list):
            return []

        out: list[int] = []
        for b in bugs:
            if isinstance(b, dict) and b.get("id") is not None:
                try:
                    out.append(int(b["id"]))
                except Exception:
                    pass
        return out

    def ingest_single_bug(self, bug_id: int) -> None:
        with self.conn.cursor() as cur:
            status, bug_payload, _ = self.request_json(
                f"/bug/{bug_id}",
                params={
                    "include_fields": (
                        "id,summary,description,status,resolution,product,component,version,"
                        "priority,severity,creator,assigned_to,creation_time,last_change_time,is_open,"
                        "creator_detail,assigned_to_detail"
                    )
                },
            )
            if status >= 400:
                self.upsert_skiplog(cur, bug_id, "bug_endpoint_error", status)
                self.conn.commit()
                self.total_skipped += 1
                return

            if not isinstance(bug_payload, dict):
                self.upsert_skiplog(cur, bug_id, "bug_payload_invalid", status)
                self.conn.commit()
                self.total_skipped += 1
                return

            self.insert_raw(cur, bug_id, "bug", bug_payload)

            bug_list = bug_payload.get("bugs")
            if not isinstance(bug_list, list) or not bug_list or not isinstance(bug_list[0], dict):
                self.upsert_skiplog(cur, bug_id, "bug_not_found_in_payload", 200)
                self.conn.commit()
                self.total_skipped += 1
                return

            b = bug_list[0]
            self.upsert_base(cur, bug_id, b)

            title = b.get("summary")
            description = b.get("description")

            # comments
            status, comments_payload, _ = self.request_json(f"/bug/{bug_id}/comment")
            if status < 400 and isinstance(comments_payload, dict):
                self.insert_raw(cur, bug_id, "comments", comments_payload)
                bug_comment_obj = comments_payload.get("bugs", {}).get(str(bug_id))
                if isinstance(bug_comment_obj, dict):
                    comments = bug_comment_obj.get("comments", [])
                    if isinstance(comments, list):
                        for c in comments:
                            if isinstance(c, dict):
                                self.upsert_comment(cur, bug_id, c)

                        if not description:
                            for c in comments:
                                if isinstance(c, dict):
                                    txt = extract_comment_text(c)
                                    if txt:
                                        description = txt
                                        break

            self.upsert_desc(cur, bug_id, title, description, b)

            # history
            status, hist_payload, _ = self.request_json(f"/bug/{bug_id}/history")
            if status < 400 and isinstance(hist_payload, dict):
                self.insert_raw(cur, bug_id, "history", hist_payload)
                self.insert_hist(cur, bug_id, hist_payload)

            # attachments + attachment_data
            status, attach_payload, _ = self.request_json(f"/bug/{bug_id}/attachment")
            if status < 400 and isinstance(attach_payload, dict):
                self.insert_raw(cur, bug_id, "attachments", attach_payload)
                arr = attach_payload.get("bugs", {}).get(str(bug_id), [])
                if isinstance(arr, list):
                    for a in arr:
                        if not isinstance(a, dict):
                            continue
                        aid = a.get("id")
                        if aid is None:
                            continue
                        try:
                            aid_int = int(aid)
                        except Exception:
                            continue

                        merged = dict(a)
                        status2, detail_payload, _ = self.request_json(f"/bug/attachment/{aid_int}")
                        if status2 < 400 and isinstance(detail_payload, dict):
                            self.insert_raw(cur, bug_id, "attachment_data", detail_payload)
                            amap = detail_payload.get("attachments", {})
                            one = amap.get(str(aid_int)) if isinstance(amap, dict) else None
                            if isinstance(one, dict):
                                merged = {**one, **merged}

                        data_bytes, data_sha, is_truncated = decode_data_b64(merged.get("data"))
                        self.upsert_attach(cur, bug_id, aid_int, merged, data_bytes, data_sha, is_truncated)

            self.conn.commit()
            self.total_ingested += 1

    def run(
        self,
        products_override: list[str] | None,
        max_products: int | None,
        max_bugs: int | None,
        start_product: str | None,
    ) -> None:
        self.ensure_state_table()
        products = self.list_products(products_override=products_override)

        if start_product:
            products = [p for p in products if p >= start_product]
        if max_products is not None and max_products > 0:
            products = products[:max_products]

        print(f"[INFO] products={len(products)} mode={self.mode} page_size={self.page_size}")

        processed = 0
        for idx, product in enumerate(products, start=1):
            offset = self.get_product_offset(product)
            print(f"[INFO] product {idx}/{len(products)}={product} resume_offset={offset}")

            while True:
                ids = self.list_bug_ids_page(product=product, offset=offset)
                if not ids:
                    self.set_product_offset(product, offset, done=True)
                    print(f"[INFO] product done: {product}")
                    break

                print(f"[INFO] product={product} offset={offset} page_ids={len(ids)}")

                for bid in ids:
                    self.ingest_single_bug(bid)
                    processed += 1
                    if max_bugs is not None and max_bugs > 0 and processed >= max_bugs:
                        self.set_product_offset(product, offset, done=False)
                        print("[INFO] max_bugs reached. stop.")
                        return

                offset += self.page_size
                self.set_product_offset(product, offset, done=False)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Collect Eclipse Bugzilla by product+offset with resume.")
    p.add_argument("--base-url", default=os.getenv("BUGZILLA_BASE", "https://bugs.eclipse.org/bugs/rest"))
    p.add_argument("--mode", choices=["all", "closed"], default=os.getenv("BUGZILLA_MODE", "all"))
    p.add_argument("--page-size", type=int, default=int(os.getenv("BUGZILLA_PAGE_SIZE", "200")))
    p.add_argument("--max-products", type=int, default=None)
    p.add_argument("--max-bugs", type=int, default=None)
    p.add_argument("--start-product", default=None)
    p.add_argument("--products", default=None, help="comma-separated product names override")
    p.add_argument("--resume-key", default=os.getenv("ECLIPSE_RESUME_KEY", "eclipse_full_v1"))
    p.add_argument("--sleep-seconds", type=float, default=float(os.getenv("BUGZILLA_SLEEP_SECONDS", "0.25")))
    p.add_argument("--jitter-seconds", type=float, default=float(os.getenv("BUGZILLA_JITTER_SECONDS", "0.15")))
    p.add_argument("--timeout-seconds", type=float, default=float(os.getenv("GBTD_TIMEOUT_SECONDS", "20")))
    p.add_argument("--max-retries", type=int, default=int(os.getenv("BUGZILLA_MAX_RETRIES", "5")))
    return p.parse_args()


def main() -> None:
    load_env_file(".env")
    args = parse_args()
    cfg = AppConfig()

    products_override = None
    if args.products:
        products_override = [x.strip() for x in args.products.split(",") if x.strip()]

    collector = BugzillaCollector(
        db_url=cfg.database_url,
        base_url=args.base_url,
        user_agent=cfg.user_agent,
        timeout_seconds=args.timeout_seconds,
        sleep_seconds=args.sleep_seconds,
        jitter_seconds=args.jitter_seconds,
        max_retries=args.max_retries,
        resume_key=args.resume_key,
        mode=args.mode,
        page_size=args.page_size,
    )

    t0 = time.time()
    try:
        collector.run(
            products_override=products_override,
            max_products=args.max_products,
            max_bugs=args.max_bugs,
            start_product=args.start_product,
        )
        elapsed = time.time() - t0
        print(
            f"[DONE] elapsed_sec={elapsed:.1f} "
            f"requests={collector.total_requests} ingested={collector.total_ingested} skipped={collector.total_skipped}"
        )
    finally:
        collector.close()


if __name__ == "__main__":
    main()
