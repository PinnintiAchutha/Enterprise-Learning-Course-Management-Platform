"""Data transformation and normalization pipelines for Transcript."""

from typing import Any, Dict, List
from transcripts.repository import TranscriptDTO


class TranscriptDataTransformer:
    """Transforms raw dictionaries and DTOs for client APIs and data pipelines."""

    @staticmethod
    def transform_for_frontend(dto: TranscriptDTO) -> Dict[str, Any]:
        """Convert DTO into formatted UI-ready presentation dictionary."""
        return {
            "id": dto.id,
            "uuid": dto.uuid,
            "displayName": dto.name,
            "statusBadge": dto.status,
            "isActive": dto.status in ("ACTIVE", "PUBLISHED"),
            "formattedCreatedAt": dto.created_at[:10] if dto.created_at else "",
            "rawMetadata": dto.metadata
        }

    @staticmethod
    def batch_transform_for_frontend(dtos: List[TranscriptDTO]) -> List[Dict[str, Any]]:
        """Transform list of DTOs for frontend table consumption."""
        return [TranscriptDataTransformer.transform_for_frontend(d) for d in dtos]
