import logging
from concurrent.futures import ThreadPoolExecutor

import grpc
from recommendations.v1 import recommendations_pb2_grpc as pb_grpc

from photo_recommender.common.config import ServingSettings
from photo_recommender.storage.postgres import create_postgres_engine

from .repository import RecommendationRepository
from .service import RecommendationService

def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = ServingSettings() # pyright: ignore[reportCallIssue]

    engine = create_postgres_engine(
        username=settings.postgres_ml_view_user,
        password=settings.postgres_ml_view_password,
        host=settings.postgres_host,
        port=settings.postgres_port,
        database=settings.postgres_ml_db,
        pool_pre_ping=True,
        pool_size=4,
        max_overflow=0,
        pool_timeout=0.4,
        connect_args={
            "connect_timeout": 2,
            "options": f"-c statement_timeout={settings.recommendations_db_timeout_ms}",
        },
    )

    repository = RecommendationRepository(
        engine, settings.recommendations_encoder_version
    )

    with ThreadPoolExecutor(max_workers=4) as executor:
        server = grpc.server(executor, maximum_concurrent_rpcs=4)
        pb_grpc.add_RecommendationServiceServicer_to_server(
            RecommendationService(repository), server
        )

        try:
            server.add_insecure_port(settings.recommendations_addr)
            server.start()
            logging.info("RecSys listening on %s", settings.recommendations_addr)
            server.wait_for_termination()
        except KeyboardInterrupt:
            pass
        finally:
            server.stop(grace=5).wait()
            engine.dispose()


if __name__ == "__main__":
    main()
