# scripts/ingest_one_eclipse_bug.py
from __future__ import annotations

import base64
import hashlib
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.types.json import Jsonb

from gbtd_infra.config import AppConfig


def load_env_file(path: str = ".env") -> None:
    """
    Minimal .env loader (without `source .env`).
    Existing OS env values are kept as-is.
    """
    p = Path(path)
    if not p.exists():
        return

    for raw_line in p.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            continue

        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()

        # Unquoted inline comment strip: FOO=bar # note
        if val and not (val.startswith('"') or val.startswith("'")) and " #" in val:
            val = val.split(" #", 1)[0].strip()

        # Remove surrounding quotes
        if len(val) >= 2 and ((val[0] == '"' and val[-1] == '"') or (val[0] == "'" and val[-1] == "'")):
            val = val[1:-1]

        os.environ.setdefault(key, val)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def to_dt(v: Any) -> datetime | None:
    if not v:
        return None
    if isinstance(v, datetime):
        return v
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except Exception:
        return None


def by_bug_key(obj: Any, bug_id: int) -> Any:
    if not isinstance(obj, dict):
        return None
    return obj.get(str(bug_id)) or obj.get(bug_id)


def extract_actor(value: Any) -> str | None:
    """
    Handles possible actor shapes:
    - "foo@bar.com"
    - {"name": "..."} / {"real_name": "..."} / {"email": "..."}
    """
    if value is None:
        return None
    if isinstance(value, str):
        s = value.strip()
        return s or None
    if isinstance(value, dict):
        for k in ("name", "real_name", "email", "login", "username"):
            if k in value and value[k]:
                s = str(value[k]).strip()
                if s:
                    return s
    s = str(value).strip()
    return s or None


def extract_comment_author(comment_obj: dict[str, Any]) -> str | None:
    """
    Bugzilla comment author can appear as creator/author in different instances.
    """
    for k in ("creator", "author", "who", "user"):
        if k in comment_obj and comment_obj[k]:
            return extract_actor(comment_obj[k])
    return None


def extract_comment_text(comment_obj: dict[str, Any]) -> str | None:
    for k in ("text", "body", "comment"):
        if k in comment_obj and comment_obj[k] is not None:
            s = str(comment_obj[k])
            return s
    return None


def decode_data_b64(s: Any) -> tuple[bytes | None, str | None, bool]:
    if not s:
        return None, None, True
    if not isinstance(s, str):
        return None, None, True
    try:
        b = base64.b64decode(s)
        return b, hashlib.sha256(b).hexdigest(), False
    except Exception:
        return None, None, True


def insert_raw(cur, bug_id: int, endpoint: str, payload: Any) -> None:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    sha = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    cur.execute(
        """
        INSERT INTO eclipse_raw (bug_id, api_endpoint, payload_sha256, raw_payload, fetched_at)
        VALUES (%s, %s, %s, %s, now())
        ON CONFLICT (bug_id, api_endpoint, payload_sha256) DO NOTHING
        """,
        (bug_id, endpoint, sha, Jsonb(payload)),
    )


def upsert_skiplog(cur, bug_id: int, reason: str, status: int | None) -> None:
    cur.execute(
        """
        INSERT INTO eclipse_skiplog (bug_id, reason, http_status, last_seen)
        VALUES (%s, %s, %s, now())
        ON CONFLICT (bug_id) DO UPDATE
        SET reason = EXCLUDED.reason,
            http_status = EXCLUDED.http_status,
            last_seen = now()
        """,
        (bug_id, reason, status),
    )


def upsert_base(cur, bug_id: int, b: dict[str, Any]) -> None:
    status_raw = b.get("status")
    resolution_raw = b.get("resolution")
    is_open = b.get("is_open")
    if is_open is None:
        is_open = str(status_raw).upper() not in {"RESOLVED", "VERIFIED", "CLOSED"}

    reporter = extract_actor(b.get("creator"))
    assignee = extract_actor(b.get("assigned_to"))

    cur.execute(
        """
        INSERT INTO eclipse_base (
            bug_id, status, resolution, product, component, version, priority, severity,
            reporter, assigned_to, creation_time, last_change_time, is_open, extra_json, last_ingested_at
        )
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now())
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
            last_ingested_at = now()
        """,
        (
            bug_id,
            status_raw,
            resolution_raw,
            b.get("product"),
            b.get("component"),
            b.get("version"),
            b.get("priority"),
            b.get("severity"),
            reporter,
            assignee,
            to_dt(b.get("creation_time")),
            to_dt(b.get("last_change_time")),
            bool(is_open),
            Jsonb(b),
        ),
    )


def upsert_desc(cur, bug_id: int, title: str | None, description: str | None, extra_json: dict[str, Any]) -> None:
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


def upsert_comment(cur, bug_id: int, c: dict[str, Any]) -> bool:
    cid = c.get("id")
    if cid is None:
        return False
    try:
        cid_int = int(cid)
    except Exception:
        return False

    author = extract_comment_author(c)
    body = extract_comment_text(c)
    created = to_dt(c.get("time") or c.get("creation_time") or c.get("created_at"))
    is_private = bool(c.get("is_private", False))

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
        (bug_id, cid_int, author, body, created, is_private, Jsonb(c)),
    )
    return True


def insert_hist_changes(cur, bug_id: int, history_payload: dict[str, Any]) -> int:
    cnt = 0
    bugs = history_payload.get("bugs", [])
    if not isinstance(bugs, list):
        return cnt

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
                cnt += 1
    return cnt


def upsert_attachment(cur, bug_id: int, aid: int, a: dict[str, Any], data_bytes: bytes | None, data_sha: str | None, is_truncated: bool) -> None:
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


def main() -> None:
    load_env_file(".env")

    cfg = AppConfig()
    db_url = cfg.database_url.replace("postgresql+psycopg://", "postgresql://", 1)

    base = os.getenv("BUGZILLA_BASE", "https://bugs.eclipse.org/bugs/rest").rstrip("/")
    bug_id = int(os.getenv("BUG_ID", "1000"))
    user_agent = cfg.user_agent or "GBTD-Eclipse-OneShot/0.1"
    sleep_sec = float(os.getenv("BUGZILLA_SLEEP_SECONDS", "0.4"))

    with httpx.Client(timeout=30.0, headers={"User-Agent": user_agent}) as client, psycopg.connect(db_url) as conn:
        with conn.cursor() as cur:
            inserted_comments = 0
            inserted_hist_rows = 0
            upserted_attach = 0

            # 1) BUG(BASE) endpoint
            bug_resp = client.get(
                f"{base}/bug/{bug_id}",
                params={
                    "include_fields": (
                        "id,summary,description,status,resolution,product,component,version,"
                        "priority,severity,creator,assigned_to,creation_time,last_change_time,is_open"
                    )
                },
            )

            if bug_resp.status_code >= 400:
                upsert_skiplog(cur, bug_id, "bug_endpoint_error", bug_resp.status_code)
                conn.commit()
                print(f"SKIP bug_id={bug_id} status={bug_resp.status_code}")
                return

            bug_payload = bug_resp.json()
            insert_raw(cur, bug_id, "bug", bug_payload)

            bug_list = bug_payload.get("bugs") if isinstance(bug_payload, dict) else None
            if not isinstance(bug_list, list) or not bug_list:
                upsert_skiplog(cur, bug_id, "bug_not_found_in_payload", 200)
                conn.commit()
                print(f"SKIP bug_id={bug_id} no bug payload")
                return

            b = bug_list[0]
            if not isinstance(b, dict):
                upsert_skiplog(cur, bug_id, "bug_payload_shape_invalid", 200)
                conn.commit()
                print(f"SKIP bug_id={bug_id} invalid bug payload shape")
                return

            upsert_base(cur, bug_id, b)
            title = b.get("summary")
            description = b.get("description")

            time.sleep(sleep_sec)

            # 2) COMMENTS endpoint
            comments_resp = client.get(f"{base}/bug/{bug_id}/comment")
            if comments_resp.status_code < 400:
                comments_payload = comments_resp.json()
                insert_raw(cur, bug_id, "comments", comments_payload)

                bug_comment_obj = by_bug_key(comments_payload.get("bugs", {}), bug_id) or {}
                comments = bug_comment_obj.get("comments", []) if isinstance(bug_comment_obj, dict) else []
                if isinstance(comments, list):
                    for c in comments:
                        if not isinstance(c, dict):
                            continue
                        if upsert_comment(cur, bug_id, c):
                            inserted_comments += 1

                    # Description fallback: first comment text
                    if not description:
                        for c in comments:
                            if not isinstance(c, dict):
                                continue
                            txt = extract_comment_text(c)
                            if txt:
                                description = txt
                                break

            time.sleep(sleep_sec)

            # DESC upsert after comment fallback
            upsert_desc(
                cur,
                bug_id=bug_id,
                title=title,
                description=description,
                extra_json=b,
            )

            # 3) HISTORY endpoint
            history_resp = client.get(f"{base}/bug/{bug_id}/history")
            if history_resp.status_code < 400:
                history_payload = history_resp.json()
                insert_raw(cur, bug_id, "history", history_payload)
                inserted_hist_rows = insert_hist_changes(cur, bug_id, history_payload)

            time.sleep(sleep_sec)

            # 4) ATTACHMENTS endpoint + 5) ATTACHMENT_DATA endpoint (always per attachment)
            attachments_resp = client.get(f"{base}/bug/{bug_id}/attachment")
            if attachments_resp.status_code < 400:
                attachments_payload = attachments_resp.json()
                insert_raw(cur, bug_id, "attachments", attachments_payload)

                att_list = by_bug_key(attachments_payload.get("bugs", {}), bug_id) or []
                if isinstance(att_list, list):
                    for a_meta in att_list:
                        if not isinstance(a_meta, dict):
                            continue
                        aid = a_meta.get("id")
                        if aid is None:
                            continue
                        try:
                            aid_int = int(aid)
                        except Exception:
                            continue

                        # Always call attachment_data endpoint for each attachment
                        detail_resp = client.get(f"{base}/bug/attachment/{aid_int}")
                        merged = dict(a_meta)

                        if detail_resp.status_code < 400:
                            detail_payload = detail_resp.json()
                            insert_raw(cur, bug_id, "attachment_data", detail_payload)

                            amap = detail_payload.get("attachments", {})
                            detail_obj = amap.get(str(aid_int)) if isinstance(amap, dict) else None
                            if isinstance(detail_obj, dict):
                                merged = {**detail_obj, **merged}

                        data_bytes, data_sha, is_truncated = decode_data_b64(merged.get("data"))
                        upsert_attachment(
                            cur,
                            bug_id=bug_id,
                            aid=aid_int,
                            a=merged,
                            data_bytes=data_bytes,
                            data_sha=data_sha,
                            is_truncated=is_truncated,
                        )
                        upserted_attach += 1
                        time.sleep(sleep_sec)

            conn.commit()
            print(
                f"OK bug_id={bug_id} "
                f"comments_upserted={inserted_comments} "
                f"hist_rows_seen={inserted_hist_rows} "
                f"attachments_upserted={upserted_attach} "
                f"at={now_utc().isoformat()}"
            )


if __name__ == "__main__":
    main()
