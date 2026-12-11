"""Timber species and CNC router-bit candidate ingestion facade."""

from .models import (
    CutterCandidateRecord,
    IngestBatchPolicy,
    IngestBatchResult,
    MaskedRecordAudit,
    NormalizedIngestItem,
    StratumIndex,
)
from .service import TimberSpecIngestService

__all__ = [
    "CutterCandidateRecord",
    "IngestBatchPolicy",
    "IngestBatchResult",
    "MaskedRecordAudit",
    "NormalizedIngestItem",
    "StratumIndex",
    "TimberSpecIngestService",
]
