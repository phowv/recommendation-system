import hashlib
import json
import logging
from io import BytesIO

import torch

from minio import Minio
from PIL import Image, ImageOps
from sqlalchemy import Engine, text
from torch.nn.functional import normalize
from typing import  cast
from transformers import CLIPModel, CLIPImageProcessor

logger = logging.getLogger(__name__)

MODEL_NAME = "wkcn/TinyCLIP-ViT-39M-16-Text-19M-YFCC15M"
ENCODER_VERSION = MODEL_NAME
class ImageEncoder:
    def __init__(self) -> None:
        self.device = torch.device(
            "cuda" if torch.cuda.is_available() else "cpu"
        )

        self.model = cast(
            CLIPModel,
            CLIPModel.from_pretrained(
                MODEL_NAME,
                use_safetensors=True,
            ),
        )

        torch.nn.Module.to(self.model, device=self.device)
        self.model.eval()

        self.preprocess = CLIPImageProcessor.from_pretrained(
            MODEL_NAME
        )

        self.model.eval()

    @torch.inference_mode()
    def encode(self, image: Image.Image) -> list[float]:
        image = ImageOps.exif_transpose(image).convert("RGB")

        inputs = self.preprocess(
            images=image,
            return_tensors="pt",
        ).to(self.device)

        outputs = self.model.vision_model(
            pixel_values=inputs["pixel_values"]
        )

        embedding = self.model.visual_projection(
            outputs.pooler_output
        )

        embedding = normalize(embedding.float(), dim=-1)

        return embedding.squeeze(0).cpu().tolist()

def download_image(
    client: Minio,
    bucket_name: str,
    object_key: str,
) -> tuple[bytes, str | None]:
    response = client.get_object(bucket_name, object_key)

    try:
        etag = response.headers.get("ETag")

        return response.read(), etag.strip('"') if etag else None
    finally:
        response.close()
        response.release_conn()


def generate_item_embeddings(
    ml_db: Engine,
    minio_client: Minio,
) -> int:
    encoder = ImageEncoder()
    count = 0

    with ml_db.connect() as connection:
        items = connection.execute(text("""
            SELECT
                i.photo_id,
                i.bucket_name,
                i.object_key,
                i.image_hash,
                e.image_hash AS embedding_hash,
                e.object_etag
            FROM public.items i
            LEFT JOIN public.item_embeddings e
                ON e.photo_id = i.photo_id
                AND e.encoder_version = :encoder_version
            WHERE i.is_available = TRUE
        """), {
            "encoder_version": ENCODER_VERSION,
        }).mappings().all()

    for item in items:
        stat = minio_client.stat_object(
            item["bucket_name"],
            item["object_key"],
        )

        if (
            item["image_hash"] is not None
            and item["image_hash"] == item["embedding_hash"]
            and stat.etag is not None
            and stat.etag.strip('"') == item["object_etag"]
        ):
            continue

        content, etag = download_image(
            minio_client,
            item["bucket_name"],
            item["object_key"],
        )

        image_hash = hashlib.sha256(content).hexdigest()

        with Image.open(BytesIO(content)) as image:
            embedding = encoder.encode(image)

        with ml_db.begin() as connection:
            result = connection.execute(text("""
                UPDATE public.items
                SET image_hash = :image_hash
                WHERE photo_id = :photo_id
                  AND bucket_name = :bucket_name
                  AND object_key = :object_key
                  AND is_available = TRUE
            """), {
                "photo_id": item["photo_id"],
                "bucket_name": item["bucket_name"],
                "object_key": item["object_key"],
                "image_hash": image_hash,
            })

            if result.rowcount == 0:
                continue

            connection.execute(text("""
                INSERT INTO public.item_embeddings (
                    photo_id,
                    encoder_version,
                    image_embedding,
                    image_hash,
                    object_etag
                )
                VALUES (
                    :photo_id,
                    :encoder_version,
                    CAST(:embedding AS vector),
                    :image_hash,
                    :object_etag
                )
                ON CONFLICT (photo_id, encoder_version)
                DO UPDATE SET
                    image_embedding = EXCLUDED.image_embedding,
                    image_hash = EXCLUDED.image_hash,
                    object_etag = EXCLUDED.object_etag,
                    updated_at = NOW()
            """), {
                "photo_id": item["photo_id"],
                "encoder_version": ENCODER_VERSION,
                "embedding": json.dumps(embedding),
                "image_hash": image_hash,
                "object_etag": etag,
            })

        count += 1

        logger.info(
            "Image embedding generated: %s",
            item["photo_id"],
        )

    return count