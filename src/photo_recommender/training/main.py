from sqlalchemy import text
import logging

from photo_recommender.common.config import TrainingSettings
from photo_recommender.storage.postgres import create_postgres_engine
from photo_recommender.storage.object_storage import create_minio_client
from photo_recommender.training.etl import sync_all
from photo_recommender.training.features.item_embeddings import (
    generate_item_embeddings,
)

def main() -> None:
    settings = TrainingSettings() # pyright: ignore[reportCallIssue]

    main_db = create_postgres_engine(
        settings.postgres_host,
        settings.postgres_port,
        settings.postgres_db,
        settings.postgres_photos_ml_view_user,
        settings.postgres_photos_ml_view_password,
    )

    analytics_db = create_postgres_engine(
        settings.postgres_host,
        settings.postgres_port,
        settings.postgres_analytics_db,
        settings.postgres_analytics_view_user,
        settings.postgres_analytics_view_password,
    )

    ml_db = create_postgres_engine(
        settings.postgres_host,
        settings.postgres_port,
        settings.postgres_ml_db,
        settings.postgres_ml_user,
        settings.postgres_ml_password,
    )

    minio_client = create_minio_client(
        settings.minio_endpoint,
        settings.minio_ml_user,
        settings.minio_ml_password,
        settings.minio_secure,
    )

    engines = {
        "Main DB": main_db,
        "Analytics DB": analytics_db,
        "ML DB": ml_db,
    }

    try:
        for name, engine in engines.items():
            with engine.connect() as connection:
                database, user = connection.execute(
                    text("SELECT current_database(), current_user")
                ).one()

                print(f"{name}: connected to {database} as {user}")

        print("MinIO client initialized")
    finally:
        for engine in engines.values():
            engine.dispose()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        result = sync_all(
            main_db=main_db,
            analytics_db=analytics_db,
            ml_db=ml_db,
            batch_size=1000,
        )

        logging.info("ETL completed: %s", result)

        count = generate_item_embeddings(
            ml_db,
            minio_client,
        )

        logging.info("Generated image embeddings: %d", count)
    finally:
        main_db.dispose()
        analytics_db.dispose()
        ml_db.dispose()