"""Enterprise LMS Materials: Full-Text Search Indexer.

Domain Code: MAT | Module: materials.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for StudyPacket, AssetChecksum, and SnippetBundle.
"""

from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
import hashlib
import json
import math
import re
import time
import uuid

MAT_SEARCH_INDEXER_VERSION = "2.6.8"
MAT_SEARCH_INDEXER_SEED = 338
MAT_SEARCH_INDEXER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_SEARCH_INDEXER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsSearchIndexerDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.63
    checksum_ops: float = 1.4
    download_rate: float = 78.0
    version_num: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_search_indexer_338"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_mat_map(self) -> Dict[str, Any]:
        """Convert StudyPacket descriptor to canonical dictionary."""
        return {
            "materials_uid": self.materials_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "byte_size": self.byte_size,
            "checksum_ops": self.checksum_ops,
            "download_rate": self.download_rate,
            "version_num": self.version_num,
            "signature": self.signature_mat(),
        }

class MaterialsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Materials (MAT)."""

    def __init__(self):
        self._materials_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_mat(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_study_packet(self, doc_id: str, text: str) -> int:
        """Index StudyPacket document text into inverted postings."""
        tokens = self._tokenize_mat(text)
        self._materials_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_asset_checksum(self, query: str, limit: int = 18) -> List[Tuple[str, float]]:
        """Rank matching AssetChecksum documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_mat(query)
        n_docs = len(self._materials_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class MaterialsSearchIndexerStudyPacketRecord:
    """Full-Text Search Indexer record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_sein_stage: str = "UPLOADED"
    byte_size_sein: float = 16.7
    mat_sein_study__tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "study_packet"])
    mat_sein_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_sein(self, weight: float = 1.83) -> float:
        """Evaluate sein weighted byte_size score for StudyPacket."""
        mat_sein_study__raw = (self.byte_size_sein * weight) + 2.7
        mat_sein_study__clamped = max(14.0, min(88.0, mat_sein_study__raw))
        return round(mat_sein_study__clamped, 4)

    def validate_study_packet_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket search_indexer invariants and byte_size bounds [14.0, 88.0]."""
        mat_sein_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_sein_study__issues.append("MAT-sein-01: missing study_packet_id")
        if self.byte_size_sein < 14.0 or self.byte_size_sein > 88.0:
            mat_sein_study__issues.append(f"MAT-sein-01: byte_size={self.byte_size_sein} outside [14.0, 88.0]")
        if self.materials_sein_stage not in MAT_SEARCH_INDEXER_STATES:
            mat_sein_study__issues.append(f"MAT-sein-01: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_study__issues) == 0, mat_sein_study__issues


class MaterialsSearchIndexerStudyPacketProcessor:
    """Full-Text Search Indexer processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 88
    MAT_STUDY_PACKET_FACTOR = 1.83

    def __init__(self):
        self._mat_sein_study__registry: Dict[str, MaterialsSearchIndexerStudyPacketRecord] = {}
        self._mat_sein_study__audit: List[str] = []

    def upsert_study_packet_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsSearchIndexerStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in search_indexer."""
        mat_sein_study__rec = MaterialsSearchIndexerStudyPacketRecord(
            study_packet_id=rec_id,
            materials_sein_stage=stage,
            byte_size_sein=float(value),
        )
        self._mat_sein_study__registry[rec_id] = mat_sein_study__rec
        self._mat_sein_study__audit.append(f"MAT:sein:StudyPacket:{rec_id}={value:.2f}")
        return mat_sein_study__rec

    def evaluate_study_packet_cohort(self, mat_sein_study__samples: List[float]) -> Dict[str, Any]:
        """Compute StudyPacket cohort dispersion and z-score outlier count."""
        if not mat_sein_study__samples:
            return {"entity": "StudyPacket", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        mat_sein_study__scaled = [round((v * self.MAT_STUDY_PACKET_FACTOR) + 2.7, 4) for v in mat_sein_study__samples]
        mat_sein_study__n = len(mat_sein_study__scaled)
        mat_sein_study__mean = sum(mat_sein_study__scaled) / float(mat_sein_study__n)
        mat_sein_study__var = sum((x - mat_sein_study__mean) ** 2 for x in mat_sein_study__scaled) / float(mat_sein_study__n)
        mat_sein_study__std = math.sqrt(mat_sein_study__var) or 1e-6
        mat_sein_study__outliers = sum(1 for x in mat_sein_study__scaled if abs(x - mat_sein_study__mean) > 2.0 * mat_sein_study__std)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "count": mat_sein_study__n,
            "mean": round(mat_sein_study__mean, 4),
            "std_dev": round(mat_sein_study__std, 4),
            "outliers": mat_sein_study__outliers,
        }

    def filter_study_packet_above_sein(self, min_byte_size: float = 14.0) -> List[MaterialsSearchIndexerStudyPacketRecord]:
        """Return StudyPacket records in search_indexer where byte_size_sein >= threshold."""
        return [r for r in self._mat_sein_study__registry.values() if r.byte_size_sein >= min_byte_size]

    def export_study_packet_snapshot_sein(self) -> str:
        """Serialize StudyPacket search_indexer registry state as JSON snapshot."""
        mat_sein_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_sein_stage,
                "byte_size": r.byte_size_sein,
                "score": r.compute_study_packet_score_sein(),
            }
            for r in self._mat_sein_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "search_indexer", "entity": "StudyPacket", "rows": mat_sein_study__rows}, indent=2)

@dataclass
class MaterialsSearchIndexerAssetChecksumRecord:
    """Full-Text Search Indexer record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_sein_stage: str = "INDEXED"
    checksum_ops_sein: float = 28.6
    mat_sein_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "asset_checksum"])
    mat_sein_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_sein(self, weight: float = 1.15) -> float:
        """Evaluate sein weighted checksum_ops score for AssetChecksum."""
        mat_sein_asset__raw = (self.checksum_ops_sein * weight) + 3.6
        mat_sein_asset__clamped = max(25.0, min(117.0, mat_sein_asset__raw))
        return round(mat_sein_asset__clamped, 4)

    def validate_asset_checksum_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum search_indexer invariants and checksum_ops bounds [25.0, 117.0]."""
        mat_sein_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_sein_asset__issues.append("MAT-sein-02: missing asset_checksum_id")
        if self.checksum_ops_sein < 25.0 or self.checksum_ops_sein > 117.0:
            mat_sein_asset__issues.append(f"MAT-sein-02: checksum_ops={self.checksum_ops_sein} outside [25.0, 117.0]")
        if self.materials_sein_stage not in MAT_SEARCH_INDEXER_STATES:
            mat_sein_asset__issues.append(f"MAT-sein-02: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_asset__issues) == 0, mat_sein_asset__issues


class MaterialsSearchIndexerAssetChecksumProcessor:
    """Full-Text Search Indexer processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 117
    MAT_ASSET_CHECKSUM_FACTOR = 1.15

    def __init__(self):
        self._mat_sein_asset__registry: Dict[str, MaterialsSearchIndexerAssetChecksumRecord] = {}
        self._mat_sein_asset__audit: List[str] = []

    def upsert_asset_checksum_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsSearchIndexerAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in search_indexer."""
        mat_sein_asset__rec = MaterialsSearchIndexerAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_sein_stage=stage,
            checksum_ops_sein=float(value),
        )
        self._mat_sein_asset__registry[rec_id] = mat_sein_asset__rec
        self._mat_sein_asset__audit.append(f"MAT:sein:AssetChecksum:{rec_id}={value:.2f}")
        return mat_sein_asset__rec

    def smooth_asset_checksum_series(self, mat_sein_asset__series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over AssetChecksum checksum_ops time series."""
        if not mat_sein_asset__series:
            return {"entity": "AssetChecksum", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        mat_sein_asset__ema = mat_sein_asset__series[0] * self.MAT_ASSET_CHECKSUM_FACTOR
        mat_sein_asset__prev = mat_sein_asset__ema
        for mat_sein_asset__pt in mat_sein_asset__series[1:]:
            mat_sein_asset__prev = mat_sein_asset__ema
            mat_sein_asset__adj = (mat_sein_asset__pt * self.MAT_ASSET_CHECKSUM_FACTOR) + 3.6
            mat_sein_asset__ema = (alpha * mat_sein_asset__adj) + ((1.0 - alpha) * mat_sein_asset__ema)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "ema": round(mat_sein_asset__ema, 4),
            "slope": round(mat_sein_asset__ema - mat_sein_asset__prev, 4),
        }

    def filter_asset_checksum_above_sein(self, min_checksum_ops: float = 28.5) -> List[MaterialsSearchIndexerAssetChecksumRecord]:
        """Return AssetChecksum records in search_indexer where checksum_ops_sein >= threshold."""
        return [r for r in self._mat_sein_asset__registry.values() if r.checksum_ops_sein >= min_checksum_ops]

    def export_asset_checksum_snapshot_sein(self) -> str:
        """Serialize AssetChecksum search_indexer registry state as JSON snapshot."""
        mat_sein_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_sein_stage,
                "checksum_ops": r.checksum_ops_sein,
                "score": r.compute_asset_checksum_score_sein(),
            }
            for r in self._mat_sein_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "search_indexer", "entity": "AssetChecksum", "rows": mat_sein_asset__rows}, indent=2)

@dataclass
class MaterialsSearchIndexerSnippetBundleRecord:
    """Full-Text Search Indexer record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_sein_stage: str = "SHARED"
    download_rate_sein: float = 15.5
    mat_sein_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "snippet_bundle"])
    mat_sein_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_sein(self, weight: float = 1.32) -> float:
        """Evaluate sein weighted download_rate score for SnippetBundle."""
        mat_sein_snippe_raw = (self.download_rate_sein * weight) + 4.5
        mat_sein_snippe_clamped = max(11.0, min(146.0, mat_sein_snippe_raw))
        return round(mat_sein_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle search_indexer invariants and download_rate bounds [11.0, 146.0]."""
        mat_sein_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_sein_snippe_issues.append("MAT-sein-03: missing snippet_bundle_id")
        if self.download_rate_sein < 11.0 or self.download_rate_sein > 146.0:
            mat_sein_snippe_issues.append(f"MAT-sein-03: download_rate={self.download_rate_sein} outside [11.0, 146.0]")
        if self.materials_sein_stage not in MAT_SEARCH_INDEXER_STATES:
            mat_sein_snippe_issues.append(f"MAT-sein-03: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_snippe_issues) == 0, mat_sein_snippe_issues


class MaterialsSearchIndexerSnippetBundleProcessor:
    """Full-Text Search Indexer processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 146
    MAT_SNIPPET_BUNDLE_FACTOR = 1.32

    def __init__(self):
        self._mat_sein_snippe_registry: Dict[str, MaterialsSearchIndexerSnippetBundleRecord] = {}
        self._mat_sein_snippe_audit: List[str] = []

    def upsert_snippet_bundle_sein(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsSearchIndexerSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in search_indexer."""
        mat_sein_snippe_rec = MaterialsSearchIndexerSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_sein_stage=stage,
            download_rate_sein=float(value),
        )
        self._mat_sein_snippe_registry[rec_id] = mat_sein_snippe_rec
        self._mat_sein_snippe_audit.append(f"MAT:sein:SnippetBundle:{rec_id}={value:.2f}")
        return mat_sein_snippe_rec

    def quantiles_snippet_bundle_band(self, mat_sein_snippe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SnippetBundle download_rate."""
        if not mat_sein_snippe_values:
            return {"entity": "SnippetBundle", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_sein_snippe_sorted = sorted(round(v * self.MAT_SNIPPET_BUNDLE_FACTOR + 4.5, 4) for v in mat_sein_snippe_values)
        mat_sein_snippe_k = len(mat_sein_snippe_sorted) - 1
        mat_sein_snippe_p25 = mat_sein_snippe_sorted[int(0.25 * mat_sein_snippe_k)]
        mat_sein_snippe_p50 = mat_sein_snippe_sorted[int(0.50 * mat_sein_snippe_k)]
        mat_sein_snippe_p90 = mat_sein_snippe_sorted[int(0.90 * mat_sein_snippe_k)]
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "p25": mat_sein_snippe_p25,
            "p50": mat_sein_snippe_p50,
            "p90": mat_sein_snippe_p90,
        }

    def filter_snippet_bundle_above_sein(self, min_download_rate: float = 18.0) -> List[MaterialsSearchIndexerSnippetBundleRecord]:
        """Return SnippetBundle records in search_indexer where download_rate_sein >= threshold."""
        return [r for r in self._mat_sein_snippe_registry.values() if r.download_rate_sein >= min_download_rate]

    def export_snippet_bundle_snapshot_sein(self) -> str:
        """Serialize SnippetBundle search_indexer registry state as JSON snapshot."""
        mat_sein_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_sein_stage,
                "download_rate": r.download_rate_sein,
                "score": r.compute_snippet_bundle_score_sein(),
            }
            for r in self._mat_sein_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "search_indexer", "entity": "SnippetBundle", "rows": mat_sein_snippe_rows}, indent=2)

@dataclass
class MaterialsSearchIndexerSlideDeckRecord:
    """Full-Text Search Indexer record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_sein_stage: str = "DEPRECATED"
    version_num_sein: float = 22.7
    mat_sein_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "slide_deck"])
    mat_sein_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_sein(self, weight: float = 1.49) -> float:
        """Evaluate sein weighted version_num score for SlideDeck."""
        mat_sein_slide__raw = (self.version_num_sein * weight) + 0.7
        mat_sein_slide__clamped = max(22.0, min(175.0, mat_sein_slide__raw))
        return round(mat_sein_slide__clamped, 4)

    def validate_slide_deck_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck search_indexer invariants and version_num bounds [22.0, 175.0]."""
        mat_sein_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_sein_slide__issues.append("MAT-sein-04: missing slide_deck_id")
        if self.version_num_sein < 22.0 or self.version_num_sein > 175.0:
            mat_sein_slide__issues.append(f"MAT-sein-04: version_num={self.version_num_sein} outside [22.0, 175.0]")
        if self.materials_sein_stage not in MAT_SEARCH_INDEXER_STATES:
            mat_sein_slide__issues.append(f"MAT-sein-04: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_slide__issues) == 0, mat_sein_slide__issues


class MaterialsSearchIndexerSlideDeckProcessor:
    """Full-Text Search Indexer processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 175
    MAT_SLIDE_DECK_FACTOR = 1.49

    def __init__(self):
        self._mat_sein_slide__registry: Dict[str, MaterialsSearchIndexerSlideDeckRecord] = {}
        self._mat_sein_slide__audit: List[str] = []

    def upsert_slide_deck_sein(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsSearchIndexerSlideDeckRecord:
        """Create or update SlideDeck record with version_num in search_indexer."""
        mat_sein_slide__rec = MaterialsSearchIndexerSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_sein_stage=stage,
            version_num_sein=float(value),
        )
        self._mat_sein_slide__registry[rec_id] = mat_sein_slide__rec
        self._mat_sein_slide__audit.append(f"MAT:sein:SlideDeck:{rec_id}={value:.2f}")
        return mat_sein_slide__rec

    def audit_slide_deck_drift(self, mat_sein_slide__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SlideDeck threshold drift and integrity digest."""
        mat_sein_slide__breaches = [x for x in mat_sein_slide__obs if x < 22.0 or x > 175.0]
        mat_sein_slide__digest_src = f"MAT:sein:SlideDeck:{len(mat_sein_slide__obs)}:{len(mat_sein_slide__breaches)}"
        mat_sein_slide__digest = hashlib.sha256(mat_sein_slide__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_sein_slide__ratio = round(len(mat_sein_slide__breaches) / float(len(mat_sein_slide__obs)), 4) if mat_sein_slide__obs else 0.0
        return {
            "entity": "SlideDeck",
            "total": len(mat_sein_slide__obs),
            "breaches": len(mat_sein_slide__breaches),
            "breach_ratio": mat_sein_slide__ratio,
            "digest": mat_sein_slide__digest,
        }

    def filter_slide_deck_above_sein(self, min_version_num: float = 32.5) -> List[MaterialsSearchIndexerSlideDeckRecord]:
        """Return SlideDeck records in search_indexer where version_num_sein >= threshold."""
        return [r for r in self._mat_sein_slide__registry.values() if r.version_num_sein >= min_version_num]

    def export_slide_deck_snapshot_sein(self) -> str:
        """Serialize SlideDeck search_indexer registry state as JSON snapshot."""
        mat_sein_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_sein_stage,
                "version_num": r.version_num_sein,
                "score": r.compute_slide_deck_score_sein(),
            }
            for r in self._mat_sein_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "search_indexer", "entity": "SlideDeck", "rows": mat_sein_slide__rows}, indent=2)

@dataclass
class MaterialsSearchIndexerDownloadQuotaRecord:
    """Full-Text Search Indexer record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_sein_stage: str = "UPLOADED"
    byte_size_sein: float = 9.6
    mat_sein_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "download_quota"])
    mat_sein_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_sein(self, weight: float = 1.66) -> float:
        """Evaluate sein weighted byte_size score for DownloadQuota."""
        mat_sein_downlo_raw = (self.byte_size_sein * weight) + 1.6
        mat_sein_downlo_clamped = max(8.0, min(54.0, mat_sein_downlo_raw))
        return round(mat_sein_downlo_clamped, 4)

    def validate_download_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota search_indexer invariants and byte_size bounds [8.0, 54.0]."""
        mat_sein_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_sein_downlo_issues.append("MAT-sein-05: missing download_quota_id")
        if self.byte_size_sein < 8.0 or self.byte_size_sein > 54.0:
            mat_sein_downlo_issues.append(f"MAT-sein-05: byte_size={self.byte_size_sein} outside [8.0, 54.0]")
        if self.materials_sein_stage not in MAT_SEARCH_INDEXER_STATES:
            mat_sein_downlo_issues.append(f"MAT-sein-05: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_downlo_issues) == 0, mat_sein_downlo_issues


class MaterialsSearchIndexerDownloadQuotaProcessor:
    """Full-Text Search Indexer processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 54
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.66

    def __init__(self):
        self._mat_sein_downlo_registry: Dict[str, MaterialsSearchIndexerDownloadQuotaRecord] = {}
        self._mat_sein_downlo_audit: List[str] = []

    def upsert_download_quota_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsSearchIndexerDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in search_indexer."""
        mat_sein_downlo_rec = MaterialsSearchIndexerDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_sein_stage=stage,
            byte_size_sein=float(value),
        )
        self._mat_sein_downlo_registry[rec_id] = mat_sein_downlo_rec
        self._mat_sein_downlo_audit.append(f"MAT:sein:DownloadQuota:{rec_id}={value:.2f}")
        return mat_sein_downlo_rec

    def entropy_download_quota_buckets(self, mat_sein_downlo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DownloadQuota."""
        if not mat_sein_downlo_points:
            return {"entity": "DownloadQuota", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        mat_sein_downlo_lo, mat_sein_downlo_hi = min(mat_sein_downlo_points), max(mat_sein_downlo_points)
        mat_sein_downlo_span = (mat_sein_downlo_hi - mat_sein_downlo_lo) or 1.0
        mat_sein_downlo_hist = [0] * bins
        for mat_sein_downlo_p in mat_sein_downlo_points:
            mat_sein_downlo_bi = min(bins - 1, int(((mat_sein_downlo_p - mat_sein_downlo_lo) / mat_sein_downlo_span) * bins))
            mat_sein_downlo_hist[mat_sein_downlo_bi] += 1
        mat_sein_downlo_tot = float(len(mat_sein_downlo_points))
        mat_sein_downlo_ent = -sum((c / mat_sein_downlo_tot) * math.log2(c / mat_sein_downlo_tot) for c in mat_sein_downlo_hist if c > 0)
        return {
            "entity": "DownloadQuota",
            "bins": mat_sein_downlo_hist,
            "entropy": round(mat_sein_downlo_ent, 4),
        }

    def filter_download_quota_above_sein(self, min_byte_size: float = 22.0) -> List[MaterialsSearchIndexerDownloadQuotaRecord]:
        """Return DownloadQuota records in search_indexer where byte_size_sein >= threshold."""
        return [r for r in self._mat_sein_downlo_registry.values() if r.byte_size_sein >= min_byte_size]

    def export_download_quota_snapshot_sein(self) -> str:
        """Serialize DownloadQuota search_indexer registry state as JSON snapshot."""
        mat_sein_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_sein_stage,
                "byte_size": r.byte_size_sein,
                "score": r.compute_download_quota_score_sein(),
            }
            for r in self._mat_sein_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "search_indexer", "entity": "DownloadQuota", "rows": mat_sein_downlo_rows}, indent=2)

@dataclass
class MaterialsSearchIndexerVersionTagRecord:
    """Full-Text Search Indexer record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_sein_stage: str = "INDEXED"
    checksum_ops_sein: float = 21.5
    mat_sein_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "version_tag"])
    mat_sein_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_sein(self, weight: float = 1.83) -> float:
        """Evaluate sein weighted checksum_ops score for VersionTag."""
        mat_sein_versio_raw = (self.checksum_ops_sein * weight) + 2.5
        mat_sein_versio_clamped = max(19.0, min(83.0, mat_sein_versio_raw))
        return round(mat_sein_versio_clamped, 4)

    def validate_version_tag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag search_indexer invariants and checksum_ops bounds [19.0, 83.0]."""
        mat_sein_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_sein_versio_issues.append("MAT-sein-06: missing version_tag_id")
        if self.checksum_ops_sein < 19.0 or self.checksum_ops_sein > 83.0:
            mat_sein_versio_issues.append(f"MAT-sein-06: checksum_ops={self.checksum_ops_sein} outside [19.0, 83.0]")
        if self.materials_sein_stage not in MAT_SEARCH_INDEXER_STATES:
            mat_sein_versio_issues.append(f"MAT-sein-06: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_versio_issues) == 0, mat_sein_versio_issues


class MaterialsSearchIndexerVersionTagProcessor:
    """Full-Text Search Indexer processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 83
    MAT_VERSION_TAG_FACTOR = 1.83

    def __init__(self):
        self._mat_sein_versio_registry: Dict[str, MaterialsSearchIndexerVersionTagRecord] = {}
        self._mat_sein_versio_audit: List[str] = []

    def upsert_version_tag_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsSearchIndexerVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in search_indexer."""
        mat_sein_versio_rec = MaterialsSearchIndexerVersionTagRecord(
            version_tag_id=rec_id,
            materials_sein_stage=stage,
            checksum_ops_sein=float(value),
        )
        self._mat_sein_versio_registry[rec_id] = mat_sein_versio_rec
        self._mat_sein_versio_audit.append(f"MAT:sein:VersionTag:{rec_id}={value:.2f}")
        return mat_sein_versio_rec

    def evaluate_version_tag_cohort(self, mat_sein_versio_samples: List[float]) -> Dict[str, Any]:
        """Compute VersionTag cohort dispersion and z-score outlier count."""
        if not mat_sein_versio_samples:
            return {"entity": "VersionTag", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        mat_sein_versio_scaled = [round((v * self.MAT_VERSION_TAG_FACTOR) + 2.5, 4) for v in mat_sein_versio_samples]
        mat_sein_versio_n = len(mat_sein_versio_scaled)
        mat_sein_versio_mean = sum(mat_sein_versio_scaled) / float(mat_sein_versio_n)
        mat_sein_versio_var = sum((x - mat_sein_versio_mean) ** 2 for x in mat_sein_versio_scaled) / float(mat_sein_versio_n)
        mat_sein_versio_std = math.sqrt(mat_sein_versio_var) or 1e-6
        mat_sein_versio_outliers = sum(1 for x in mat_sein_versio_scaled if abs(x - mat_sein_versio_mean) > 2.0 * mat_sein_versio_std)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "count": mat_sein_versio_n,
            "mean": round(mat_sein_versio_mean, 4),
            "std_dev": round(mat_sein_versio_std, 4),
            "outliers": mat_sein_versio_outliers,
        }

    def filter_version_tag_above_sein(self, min_checksum_ops: float = 36.5) -> List[MaterialsSearchIndexerVersionTagRecord]:
        """Return VersionTag records in search_indexer where checksum_ops_sein >= threshold."""
        return [r for r in self._mat_sein_versio_registry.values() if r.checksum_ops_sein >= min_checksum_ops]

    def export_version_tag_snapshot_sein(self) -> str:
        """Serialize VersionTag search_indexer registry state as JSON snapshot."""
        mat_sein_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_sein_stage,
                "checksum_ops": r.checksum_ops_sein,
                "score": r.compute_version_tag_score_sein(),
            }
            for r in self._mat_sein_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "search_indexer", "entity": "VersionTag", "rows": mat_sein_versio_rows}, indent=2)
