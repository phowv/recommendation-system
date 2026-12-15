import hashlib
import json
from collections.abc import Sequence

from sqlalchemy import Engine, text


def calculate_text_hash(
    title: str,
    description: str,
    tags: Sequence[str],
) -> str:
    content = json.dumps(
        [title, description, sorted(set(tags))],
        ensure_ascii=False,
        separators=(",", ":"),
    )

    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def sync_items(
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
            SELECT
                photo_id,
                owner_id,
                title,
                description,
                tags,
                bucket_name,
                object_key,
                likes_count,
                is_available,
                created_at,
                updated_at,
                took_at
            FROM ml_export.items
        """)).mappings()

        for batch in rows.partitions(batch_size):
            records = []

            for row in batch:
                item = dict(row)

                item["title"] = item["title"] or ""
                item["description"] = item["description"] or ""
                item["tags"] = sorted(set(item["tags"] or []))
                item["likes_count"] = item["likes_count"] or 0
                item["synced_at"] = synced_at

                item["text_hash"] = calculate_text_hash(
                    item["title"],
                    item["description"],
                    item["tags"],
                )

                records.append(item)

            target.execute(text("""
                INSERT INTO public.items AS old (
                    photo_id,
                    owner_id,
                    title,
                    description,
                    tags,
                    bucket_name,
                    object_key,
                    text_hash,
                    likes_count,
                    is_available,
                    created_at,
                    updated_at,
                    took_at,
                    synced_at
                )
                VALUES (
                    :photo_id,
                    :owner_id,
                    :title,
                    :description,
                    CAST(:tags AS text[]),
                    :bucket_name,
                    :object_key,
                    :text_hash,
                    :likes_count,
                    :is_available,
                    :created_at,
                    :updated_at,
                    :took_at,
                    :synced_at
                )
                ON CONFLICT (photo_id) DO UPDATE SET
                    owner_id = EXCLUDED.owner_id,
                    title = EXCLUDED.title,
                    description = EXCLUDED.description,
                    tags = EXCLUDED.tags,
                    image_hash = CASE
                        WHEN (old.bucket_name, old.object_key)
                            IS DISTINCT FROM
                            (EXCLUDED.bucket_name, EXCLUDED.object_key)
                        THEN NULL
                        ELSE old.image_hash
                    END,
                    bucket_name = EXCLUDED.bucket_name,
                    object_key = EXCLUDED.object_key,
                    text_hash = EXCLUDED.text_hash,
                    likes_count = EXCLUDED.likes_count,
                    is_available = EXCLUDED.is_available,
                    created_at = EXCLUDED.created_at,
                    updated_at = EXCLUDED.updated_at,
                    took_at = EXCLUDED.took_at,
                    synced_at = EXCLUDED.synced_at
            """), records)

            count += len(records)

        target.execute(text("""
            UPDATE public.items
            SET is_available = FALSE
            WHERE is_available
              AND synced_at IS DISTINCT FROM :synced_at
        """), {"synced_at": synced_at})

    return count