import logging
from uuid import UUID

import grpc
from recommendations.v1 import recommendations_pb2 as pb
from recommendations.v1 import recommendations_pb2_grpc as pb_grpc
from sqlalchemy.exc import SQLAlchemyError

from .repository import RecommendationRepository


logger = logging.getLogger(__name__)


class RecommendationService(pb_grpc.RecommendationServiceServicer):
    def __init__(self, repository: RecommendationRepository) -> None:
        self.repository = repository

    def GetRecommendations(
        self,
        request: pb.GetRecommendationsRequest,
        context: grpc.ServicerContext,
    ) -> pb.GetRecommendationsResponse:
        if not 1 <= request.limit <= 100:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "limit must be between 1 and 100")

        if request.offset > 2**63 - 1:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "offset is too large")

        user_id = None

        if request.HasField("user_id"):
            try:
                user_id = UUID(request.user_id)
            except ValueError:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid user_id")

        try:
            photo_ids, total = self.repository.get_recommendations(
                user_id, request.offset, request.limit
            )
        except SQLAlchemyError:
            logger.exception("Failed to get recommendations")
            context.abort(grpc.StatusCode.UNAVAILABLE, "recommendations unavailable")
            raise

        return pb.GetRecommendationsResponse(photo_ids=photo_ids, total=total)
