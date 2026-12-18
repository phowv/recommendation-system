from sqlalchemy import create_engine, URL, Engine
from pydantic import SecretStr


def create_postgres_engine(
    host: str,
    port: int,
    database: str,
    username: str,
    password: SecretStr,
    **engine_params,
) -> Engine:
    url = URL.create(
        drivername="postgresql+psycopg",
        username=username,
        password=password.get_secret_value(),
        host=host,
        port=port,
        database=database,
    )

    return create_engine(
        url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=5,
        **engine_params,
    )