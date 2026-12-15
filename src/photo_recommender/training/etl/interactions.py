import json
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import Connection, Engine, text

from .sessions import load_session_user_ids


PHOTO_EVENTS = frozenset({
    "photo_impression", "photo_click", "photo_original_open", "photo_view_duration"
})
IGNORED_EVENTS = frozenset({"collection_open", "profile_open"})
SOURCES = frozenset({"home", "profile", "collection", "direct"})
PIPELINE_NAME = "sync_interactions"


def optional_uuid(value: object) -> UUID | None:
    return UUID(str(value)) if value is not None else None


def optional_nonnegative_int(value: object, maximum: int) -> int | None:
    if value is None:
        return None
    if type(value) is not int or not 0 <= value <= maximum:
        raise ValueError("Invalid nonnegative integer")
    return value


def normalize_event(event: dict) -> dict:
    payload = event["payload"]
    if not isinstance(payload, dict):
        raise ValueError("Expected JSON object")
    source = payload.get("source")
    if not isinstance(source, str) or source not in SOURCES:
        raise ValueError("Invalid source")
    duration_ms = optional_nonnegative_int(payload.get("duration_ms"), 2**63 - 1)
    if event["event_type"] == "photo_view_duration" and duration_ms is None:
        raise ValueError("Missing duration_ms")
    return {
        "event_id": event["event_id"],
        "session_id": event["session_id"],
        "event_type": event["event_type"],
        "occurred_at": event["occurred_at"],
        "received_at": event["received_at"],
        "schema_version": event["schema_version"],
        "photo_id": UUID(str(payload["photo_id"])),
        "source": source,
        "position": optional_nonnegative_int(payload.get("position"), 2**31 - 1),
        "impression_id": optional_uuid(payload.get("impression_id")),
        "view_id": optional_uuid(payload.get("view_id")),
        "duration_ms": duration_ms,
    }


def load_state(ml_db: Engine) -> tuple[datetime | None, str | None, datetime | None]:
    with ml_db.connect() as conn:
        state = conn.execute(text("""
            SELECT cursor FROM public.pipeline_state WHERE pipeline_name = :name
        """), {"name": PIPELINE_NAME}).scalar_one_or_none() or {}
    highwater = datetime.fromisoformat(state["received_at"]) if state.get("received_at") else None
    pending = datetime.fromisoformat(state["retry_from"]) if state.get("retry_from") else None
    return highwater, state.get("event_id"), pending


def save_state(conn: Connection, highwater: datetime | None, event_id: str | None,
               retry_from: datetime | None) -> None:
    cursor = json.dumps({
        "received_at": highwater.isoformat() if highwater else None,
        "event_id": event_id,
        "retry_from": retry_from.isoformat() if retry_from else None,
    })
    conn.execute(text("""
        INSERT INTO public.pipeline_state (pipeline_name, cursor, updated_at)
        VALUES (:name, CAST(:cursor AS jsonb), NOW())
        ON CONFLICT (pipeline_name) DO UPDATE SET
            cursor = EXCLUDED.cursor, updated_at = EXCLUDED.updated_at
    """), {"name": PIPELINE_NAME, "cursor": cursor})


def earliest(*values: datetime | None) -> datetime | None:
    return min((value for value in values if value is not None), default=None)


def sync_interactions(main_db: Engine, analytics_db: Engine, ml_db: Engine,
                      batch_size: int = 1000,
                      overlap: timedelta = timedelta(hours=1)) -> dict[str, int]:
    if batch_size <= 0 or overlap < timedelta(0):
        raise ValueError("Invalid synchronization configuration")
    highwater, highwater_id, old_retry = load_state(ml_db)
    since = earliest(highwater - overlap if highwater else None, old_retry)
    if highwater is None:
        since = None
    new_retry = None
    stats = {"scanned": 0, "inserted": 0, "existing": 0, "ignored": 0, "invalid": 0, "unsupported": 0, "pending": 0, "missing_session": 0, "missing_user": 0, "missing_item": 0}
    query = """
        SELECT event_id, session_id, event_type, occurred_at, received_at,
               schema_version, payload FROM public.events
    """
    params = {}
    if since is not None:
        query += " WHERE received_at >= :since"
        params["since"] = since
    query += " ORDER BY received_at, event_id"

    with analytics_db.connect() as source, main_db.connect() as main:
        rows = source.execution_options(yield_per=batch_size).execute(
            text(query), params
        ).mappings()
        for batch in rows.partitions(batch_size):
            with ml_db.begin() as target:
                stats["scanned"] += len(batch)
                existing = set(target.execute(text("""
                    SELECT event_id FROM public.interactions
                    WHERE event_id = ANY(CAST(:ids AS uuid[]))
                """), {"ids": [row["event_id"] for row in batch]}).scalars())
                candidates = []
                for row in batch:
                    if row["event_id"] in existing:
                        stats["existing"] += 1
                        continue
                    if row["event_type"] in IGNORED_EVENTS:
                        stats["ignored"] += 1
                        continue
                    if row["schema_version"] != 1 or row["event_type"] not in PHOTO_EVENTS:
                        stats["unsupported"] += 1
                        new_retry = earliest(new_retry, row["received_at"])
                        continue
                    try:
                        candidates.append(normalize_event(dict(row)))
                    except (ValueError, KeyError, TypeError):
                        stats["invalid"] += 1

                records = []
                if candidates:
                    sessions = load_session_user_ids(
                        main, (row["session_id"] for row in candidates)
                    )
                    user_ids = list(set(sessions.values()))
                    known_users = set(target.execute(text("""
                        SELECT user_id FROM public.users
                        WHERE user_id = ANY(CAST(:ids AS uuid[]))
                    """), {"ids": user_ids}).scalars())
                    known_items = set(target.execute(text("""
                        SELECT photo_id FROM public.items
                        WHERE photo_id = ANY(CAST(:ids AS uuid[]))
                    """), {"ids": list({row["photo_id"] for row in candidates})}).scalars())
                    for row in candidates:
                        user_ml_id = sessions.get(row["session_id"])
                        if user_ml_id is None:
                            reason = "missing_session"
                        elif user_ml_id not in known_users:
                            reason = "missing_user"
                        elif row["photo_id"] not in known_items:
                            reason = "missing_item"
                        else:
                            records.append(dict(row, user_id=user_ml_id))
                            continue

                        stats[reason] += 1
                        stats["pending"] += 1
                        new_retry = earliest(new_retry, row["received_at"])

                if records:
                    result = target.execute(text("""
                        INSERT INTO public.interactions (
                            event_id, user_id, photo_id, session_id, event_type,
                            occurred_at, received_at, schema_version, source,
                            position, impression_id, view_id, duration_ms
                        ) VALUES (
                            :event_id, :user_id, :photo_id, :session_id, :event_type,
                            :occurred_at, :received_at, :schema_version, :source,
                            :position, :impression_id, :view_id, :duration_ms
                        ) ON CONFLICT (event_id) DO NOTHING
                    """), records)
                    stats["inserted"] += result.rowcount

                last = batch[-1]
                last_id = str(last["event_id"])
                if highwater is None or (last["received_at"], last_id) > (highwater, highwater_id or ""):
                    highwater, highwater_id = last["received_at"], last_id
                save_state(target, highwater, highwater_id, earliest(old_retry, new_retry))

    with ml_db.begin() as target:
        save_state(target, highwater, highwater_id, new_retry)
    return stats
