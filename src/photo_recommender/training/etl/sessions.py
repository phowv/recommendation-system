from collections.abc import Iterable
from uuid import UUID

from sqlalchemy import Connection, text


def load_session_user_ids(
    connection: Connection,
    session_ids: Iterable[UUID],
) -> dict[UUID, UUID]:
    ids = list(set(session_ids))
    if not ids:
        return {}

    rows = connection.execute(text("""
        SELECT session_id, user_id AS user_ml_id
        FROM ml_export.sessions
        WHERE session_id = ANY(CAST(:ids AS uuid[]))
    """), {"ids": ids}).mappings()

    sessions: dict[UUID, UUID] = {}
    for row in rows:
        session_id = row["session_id"]
        user_ml_id = row["user_ml_id"]
        if user_ml_id is None:
            continue
        if session_id in sessions and sessions[session_id] != user_ml_id:
            raise ValueError(f"Conflicting ML user IDs for session {session_id}")
        sessions[session_id] = user_ml_id

    return sessions
