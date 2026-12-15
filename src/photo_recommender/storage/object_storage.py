from minio import Minio
from pydantic import SecretStr


def create_minio_client(
    endpoint: str,
    username: str,
    password: SecretStr,
    secure: bool,
) -> Minio:
    return Minio(
        endpoint=endpoint,
        access_key=username,
        secret_key=password.get_secret_value(),
        secure=secure,
    )