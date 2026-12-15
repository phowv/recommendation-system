import logging

from sqlalchemy import Engine, text

from .users import sync_users
from .items import sync_items
from .interactions import sync_interactions


logger = logging.getLogger(__name__)
PIPELINE_LOCK = 724020


def sync_all(
    main_db: Engine,
    analytics_db: Engine,
    ml_db: Engine,
    batch_size: int = 1000,
) -> dict:
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    with ml_db.connect() as lock:
        acquired = lock.execute(
            text("SELECT pg_try_advisory_lock(:key)"),
            {"key": PIPELINE_LOCK},
        ).scalar_one()

        lock.commit()

        if not acquired:
            raise RuntimeError("ETL pipeline is already running")

        try:
            users = sync_users(main_db, ml_db, batch_size)
            logger.info("Users synchronized: %d", users)

            items = sync_items(main_db, ml_db, batch_size)
            logger.info("Items synchronized: %d", items)

            interactions = sync_interactions(
                main_db,
                analytics_db,
                ml_db,
                batch_size,
            )
            logger.info("Interactions: %s", interactions)

            return {
                "users": users,
                "items": items,
                "interactions": interactions,
            }
        finally:
            try:
                lock.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": PIPELINE_LOCK},
                )
                lock.commit()
            except Exception:
                lock.invalidate()
                raise