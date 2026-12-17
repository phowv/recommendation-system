from uuid import UUID

from sqlalchemy import Engine, text


RECOMMENDATIONS_QUERY = text("""
WITH active_user AS (
    SELECT user_id
    FROM public.users
    WHERE user_id = CAST(:user_id AS uuid) AND is_active
),
seen AS (
    SELECT photo_id,
           MAX(CASE event_type
               WHEN 'photo_impression' THEN 1
               WHEN 'photo_click' THEN 2
               WHEN 'photo_view_duration' THEN 2
               WHEN 'photo_original_open' THEN 3
               ELSE 0
           END) AS penalty
    FROM public.interactions
    WHERE user_id = (SELECT user_id FROM active_user)
      AND occurred_at >= NOW() - INTERVAL '30 days'
    GROUP BY photo_id
),
eligible AS (
    SELECT i.photo_id, i.likes_count, i.created_at
    FROM public.items i
    WHERE i.is_available
),
seed_weights AS (
    SELECT photo_id,
           SUM(CASE event_type
               WHEN 'photo_click' THEN 1
               WHEN 'photo_original_open' THEN 3
           END) AS weight
    FROM public.interactions
    WHERE user_id = (SELECT user_id FROM active_user)
      AND occurred_at >= NOW() - INTERVAL '30 days'
      AND event_type IN ('photo_click', 'photo_original_open')
    GROUP BY photo_id
),
seeds AS (
    SELECT e.photo_id, e.image_embedding, w.weight
    FROM seed_weights w
    JOIN public.item_embeddings e ON e.photo_id = w.photo_id
    JOIN public.items i ON i.photo_id = w.photo_id
    WHERE e.encoder_version = :encoder_version AND i.is_available
    ORDER BY w.weight DESC, e.photo_id
    LIMIT 5
),
personalized AS (
    SELECT n.photo_id,
           MAX(s.weight * (1 - n.distance)) AS score
    FROM seeds s
    CROSS JOIN LATERAL (
        SELECT e.photo_id,
               e.image_embedding <=> s.image_embedding AS distance
        FROM public.item_embeddings e
        WHERE e.encoder_version = :encoder_version
          AND EXISTS (
              SELECT 1 FROM eligible i WHERE i.photo_id = e.photo_id
          )
          AND e.photo_id <> s.photo_id
        ORDER BY e.image_embedding <=> s.image_embedding
        LIMIT 100
    ) n
    WHERE n.distance < 1
    GROUP BY n.photo_id
),
popular AS (
    SELECT photo_id,
           SUM(CASE event_type
               WHEN 'photo_click' THEN 1
               WHEN 'photo_original_open' THEN 3
           END) AS score
    FROM public.interactions
    WHERE occurred_at >= NOW() - INTERVAL '7 days'
      AND event_type IN ('photo_click', 'photo_original_open')
    GROUP BY photo_id
),
ranked AS (
    SELECT i.photo_id,
           i.created_at,
           i.likes_count,
           COALESCE(s.penalty, 0) AS penalty,
           p.score AS personal_score,
           COALESCE(pop.score, 0) AS popularity_score
    FROM eligible i
    LEFT JOIN seen s ON s.photo_id = i.photo_id
    LEFT JOIN personalized p ON p.photo_id = i.photo_id
    LEFT JOIN popular pop ON pop.photo_id = i.photo_id
)
SELECT
    (SELECT COUNT(*) FROM ranked) AS total,
    ARRAY(
        SELECT photo_id
        FROM ranked
        ORDER BY penalty ASC,
            personal_score DESC NULLS LAST,
            popularity_score DESC,
            likes_count DESC NULLS LAST,
            created_at DESC NULLS LAST,
            photo_id
        LIMIT :limit OFFSET :offset
    ) AS photo_ids
""")


class RecommendationRepository:
    def __init__(self, engine: Engine, encoder_version: str) -> None:
        self.engine = engine
        self.encoder_version = encoder_version

    def get_recommendations(
        self,
        user_id: UUID | None,
        offset: int,
        limit: int,
    ) -> tuple[list[str], int]:
        with self.engine.begin() as conn:
            conn.execute(text("SET LOCAL hnsw.ef_search = 200"))
            row = conn.execute(
                RECOMMENDATIONS_QUERY,
                {
                    "user_id": user_id,
                    "offset": offset,
                    "limit": limit,
                    "encoder_version": self.encoder_version,
                },
            ).mappings().one()

        return [str(photo_id) for photo_id in row["photo_ids"]], int(row["total"])
