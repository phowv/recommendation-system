from sqlalchemy import Engine, text


def sync_users(
    main_db: Engine,
    ml_db: Engine,
    batch_size: int = 1000,
) -> int:
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    count = 0

    with main_db.connect() as source, ml_db.begin() as target:
        synced_at = target.execute(
            text("SELECT CURRENT_TIMESTAMP")
        ).scalar_one()

        rows = source.execution_options(yield_per=batch_size).execute(text("""
            SELECT user_id, created_at, is_active
            FROM ml_export.users
        """)).mappings()

        for batch in rows.partitions(batch_size):
            target.execute(text("""
                INSERT INTO public.users (
                    user_id,
                    created_at,
                    is_active,
                    synced_at
                )
                VALUES (
                    :user_id,
                    :created_at,
                    :is_active,
                    :synced_at
                )
                ON CONFLICT (user_id) DO UPDATE SET
                    created_at = EXCLUDED.created_at,
                    is_active = EXCLUDED.is_active,
                    synced_at = EXCLUDED.synced_at
            """), [dict(row, synced_at=synced_at) for row in batch])

            count += len(batch)

        target.execute(text("""
            UPDATE public.users
            SET is_active = FALSE
            WHERE is_active
              AND synced_at IS DISTINCT FROM :synced_at
        """), {"synced_at": synced_at})

    return count