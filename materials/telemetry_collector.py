"""Enterprise LMS Materials: Performance Telemetry Collector.

Domain Code: MAT | Module: materials.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
MAT_TELEMETRY_COLLECTOR_SEED = 317
MAT_TELEMETRY_COLLECTOR_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_TELEMETRY_COLLECTOR_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsTelemetryCollectorDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.42
    checksum_ops: float = 1.85
    download_rate: float = 57.0
    version_num: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_telemetry_collector_317"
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

class MaterialsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Materials (MAT)."""

    def __init__(self, window_limit: int = 217):
        self.window_limit = window_limit
        self._materials_samples: Dict[str, List[float]] = defaultdict(list)
        self._materials_counters: Dict[str, int] = defaultdict(int)

    def record_study_packet_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._materials_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._materials_counters[operation] += 1

    def percentiles_asset_checksum(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for AssetChecksum."""
        vals = sorted(self._materials_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class MaterialsTelemetryCollectorStudyPacketRecord:
    """Performance Telemetry Collector record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_teco_stage: str = "UPLOADED"
    byte_size_teco: float = 19.1
    mat_teco_study__tags: List[str] = field(default_factory=lambda: ["MAT", "teco", "study_packet"])
    mat_teco_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_teco(self, weight: float = 1.62) -> float:
        """Evaluate teco weighted byte_size score for StudyPacket."""
        mat_teco_study__raw = (self.byte_size_teco * weight) + 1.1
        mat_teco_study__clamped = max(18.0, min(67.0, mat_teco_study__raw))
        return round(mat_teco_study__clamped, 4)

    def validate_study_packet_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket telemetry_collector invariants and byte_size bounds [18.0, 67.0]."""
        mat_teco_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_teco_study__issues.append("MAT-teco-01: missing study_packet_id")
        if self.byte_size_teco < 18.0 or self.byte_size_teco > 67.0:
            mat_teco_study__issues.append(f"MAT-teco-01: byte_size={self.byte_size_teco} outside [18.0, 67.0]")
        if self.materials_teco_stage not in MAT_TELEMETRY_COLLECTOR_STATES:
            mat_teco_study__issues.append(f"MAT-teco-01: invalid stage {self.materials_teco_stage}")
        return len(mat_teco_study__issues) == 0, mat_teco_study__issues


class MaterialsTelemetryCollectorStudyPacketProcessor:
    """Performance Telemetry Collector processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 67
    MAT_STUDY_PACKET_FACTOR = 1.62

    def __init__(self):
        self._mat_teco_study__registry: Dict[str, MaterialsTelemetryCollectorStudyPacketRecord] = {}
        self._mat_teco_study__audit: List[str] = []

    def upsert_study_packet_teco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsTelemetryCollectorStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in telemetry_collector."""
        mat_teco_study__rec = MaterialsTelemetryCollectorStudyPacketRecord(
            study_packet_id=rec_id,
            materials_teco_stage=stage,
            byte_size_teco=float(value),
        )
        self._mat_teco_study__registry[rec_id] = mat_teco_study__rec
        self._mat_teco_study__audit.append(f"MAT:teco:StudyPacket:{rec_id}={value:.2f}")
        return mat_teco_study__rec

    def quantiles_study_packet_band(self, mat_teco_study__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StudyPacket byte_size."""
        if not mat_teco_study__values:
            return {"entity": "StudyPacket", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_teco_study__sorted = sorted(round(v * self.MAT_STUDY_PACKET_FACTOR + 1.1, 4) for v in mat_teco_study__values)
        mat_teco_study__k = len(mat_teco_study__sorted) - 1
        mat_teco_study__p25 = mat_teco_study__sorted[int(0.25 * mat_teco_study__k)]
        mat_teco_study__p50 = mat_teco_study__sorted[int(0.50 * mat_teco_study__k)]
        mat_teco_study__p90 = mat_teco_study__sorted[int(0.90 * mat_teco_study__k)]
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "p25": mat_teco_study__p25,
            "p50": mat_teco_study__p50,
            "p90": mat_teco_study__p90,
        }

    def filter_study_packet_above_teco(self, min_byte_size: float = 18.0) -> List[MaterialsTelemetryCollectorStudyPacketRecord]:
        """Return StudyPacket records in telemetry_collector where byte_size_teco >= threshold."""
        return [r for r in self._mat_teco_study__registry.values() if r.byte_size_teco >= min_byte_size]

    def export_study_packet_snapshot_teco(self) -> str:
        """Serialize StudyPacket telemetry_collector registry state as JSON snapshot."""
        mat_teco_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_teco_stage,
                "byte_size": r.byte_size_teco,
                "score": r.compute_study_packet_score_teco(),
            }
            for r in self._mat_teco_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "telemetry_collector", "entity": "StudyPacket", "rows": mat_teco_study__rows}, indent=2)

@dataclass
class MaterialsTelemetryCollectorAssetChecksumRecord:
    """Performance Telemetry Collector record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_teco_stage: str = "INDEXED"
    checksum_ops_teco: float = 8.6
    mat_teco_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "teco", "asset_checksum"])
    mat_teco_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_teco(self, weight: float = 1.79) -> float:
        """Evaluate teco weighted checksum_ops score for AssetChecksum."""
        mat_teco_asset__raw = (self.checksum_ops_teco * weight) + 4.6
        mat_teco_asset__clamped = max(4.0, min(96.0, mat_teco_asset__raw))
        return round(mat_teco_asset__clamped, 4)

    def validate_asset_checksum_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum telemetry_collector invariants and checksum_ops bounds [4.0, 96.0]."""
        mat_teco_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_teco_asset__issues.append("MAT-teco-02: missing asset_checksum_id")
        if self.checksum_ops_teco < 4.0 or self.checksum_ops_teco > 96.0:
            mat_teco_asset__issues.append(f"MAT-teco-02: checksum_ops={self.checksum_ops_teco} outside [4.0, 96.0]")
        if self.materials_teco_stage not in MAT_TELEMETRY_COLLECTOR_STATES:
            mat_teco_asset__issues.append(f"MAT-teco-02: invalid stage {self.materials_teco_stage}")
        return len(mat_teco_asset__issues) == 0, mat_teco_asset__issues


class MaterialsTelemetryCollectorAssetChecksumProcessor:
    """Performance Telemetry Collector processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 96
    MAT_ASSET_CHECKSUM_FACTOR = 1.79

    def __init__(self):
        self._mat_teco_asset__registry: Dict[str, MaterialsTelemetryCollectorAssetChecksumRecord] = {}
        self._mat_teco_asset__audit: List[str] = []

    def upsert_asset_checksum_teco(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsTelemetryCollectorAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in telemetry_collector."""
        mat_teco_asset__rec = MaterialsTelemetryCollectorAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_teco_stage=stage,
            checksum_ops_teco=float(value),
        )
        self._mat_teco_asset__registry[rec_id] = mat_teco_asset__rec
        self._mat_teco_asset__audit.append(f"MAT:teco:AssetChecksum:{rec_id}={value:.2f}")
        return mat_teco_asset__rec

    def audit_asset_checksum_drift(self, mat_teco_asset__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AssetChecksum threshold drift and integrity digest."""
        mat_teco_asset__breaches = [x for x in mat_teco_asset__obs if x < 4.0 or x > 96.0]
        mat_teco_asset__digest_src = f"MAT:teco:AssetChecksum:{len(mat_teco_asset__obs)}:{len(mat_teco_asset__breaches)}"
        mat_teco_asset__digest = hashlib.sha256(mat_teco_asset__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_teco_asset__ratio = round(len(mat_teco_asset__breaches) / float(len(mat_teco_asset__obs)), 4) if mat_teco_asset__obs else 0.0
        return {
            "entity": "AssetChecksum",
            "total": len(mat_teco_asset__obs),
            "breaches": len(mat_teco_asset__breaches),
            "breach_ratio": mat_teco_asset__ratio,
            "digest": mat_teco_asset__digest,
        }

    def filter_asset_checksum_above_teco(self, min_checksum_ops: float = 7.5) -> List[MaterialsTelemetryCollectorAssetChecksumRecord]:
        """Return AssetChecksum records in telemetry_collector where checksum_ops_teco >= threshold."""
        return [r for r in self._mat_teco_asset__registry.values() if r.checksum_ops_teco >= min_checksum_ops]

    def export_asset_checksum_snapshot_teco(self) -> str:
        """Serialize AssetChecksum telemetry_collector registry state as JSON snapshot."""
        mat_teco_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_teco_stage,
                "checksum_ops": r.checksum_ops_teco,
                "score": r.compute_asset_checksum_score_teco(),
            }
            for r in self._mat_teco_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "telemetry_collector", "entity": "AssetChecksum", "rows": mat_teco_asset__rows}, indent=2)

@dataclass
class MaterialsTelemetryCollectorSnippetBundleRecord:
    """Performance Telemetry Collector record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_teco_stage: str = "SHARED"
    download_rate_teco: float = 18.4
    mat_teco_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "teco", "snippet_bundle"])
    mat_teco_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_teco(self, weight: float = 1.11) -> float:
        """Evaluate teco weighted download_rate score for SnippetBundle."""
        mat_teco_snippe_raw = (self.download_rate_teco * weight) + 3.4
        mat_teco_snippe_clamped = max(15.0, min(125.0, mat_teco_snippe_raw))
        return round(mat_teco_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle telemetry_collector invariants and download_rate bounds [15.0, 125.0]."""
        mat_teco_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_teco_snippe_issues.append("MAT-teco-03: missing snippet_bundle_id")
        if self.download_rate_teco < 15.0 or self.download_rate_teco > 125.0:
            mat_teco_snippe_issues.append(f"MAT-teco-03: download_rate={self.download_rate_teco} outside [15.0, 125.0]")
        if self.materials_teco_stage not in MAT_TELEMETRY_COLLECTOR_STATES:
            mat_teco_snippe_issues.append(f"MAT-teco-03: invalid stage {self.materials_teco_stage}")
        return len(mat_teco_snippe_issues) == 0, mat_teco_snippe_issues


class MaterialsTelemetryCollectorSnippetBundleProcessor:
    """Performance Telemetry Collector processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 125
    MAT_SNIPPET_BUNDLE_FACTOR = 1.11

    def __init__(self):
        self._mat_teco_snippe_registry: Dict[str, MaterialsTelemetryCollectorSnippetBundleRecord] = {}
        self._mat_teco_snippe_audit: List[str] = []

    def upsert_snippet_bundle_teco(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsTelemetryCollectorSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in telemetry_collector."""
        mat_teco_snippe_rec = MaterialsTelemetryCollectorSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_teco_stage=stage,
            download_rate_teco=float(value),
        )
        self._mat_teco_snippe_registry[rec_id] = mat_teco_snippe_rec
        self._mat_teco_snippe_audit.append(f"MAT:teco:SnippetBundle:{rec_id}={value:.2f}")
        return mat_teco_snippe_rec

    def entropy_snippet_bundle_buckets(self, mat_teco_snippe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SnippetBundle."""
        if not mat_teco_snippe_points:
            return {"entity": "SnippetBundle", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        mat_teco_snippe_lo, mat_teco_snippe_hi = min(mat_teco_snippe_points), max(mat_teco_snippe_points)
        mat_teco_snippe_span = (mat_teco_snippe_hi - mat_teco_snippe_lo) or 1.0
        mat_teco_snippe_hist = [0] * bins
        for mat_teco_snippe_p in mat_teco_snippe_points:
            mat_teco_snippe_bi = min(bins - 1, int(((mat_teco_snippe_p - mat_teco_snippe_lo) / mat_teco_snippe_span) * bins))
            mat_teco_snippe_hist[mat_teco_snippe_bi] += 1
        mat_teco_snippe_tot = float(len(mat_teco_snippe_points))
        mat_teco_snippe_ent = -sum((c / mat_teco_snippe_tot) * math.log2(c / mat_teco_snippe_tot) for c in mat_teco_snippe_hist if c > 0)
        return {
            "entity": "SnippetBundle",
            "bins": mat_teco_snippe_hist,
            "entropy": round(mat_teco_snippe_ent, 4),
        }

    def filter_snippet_bundle_above_teco(self, min_download_rate: float = 22.0) -> List[MaterialsTelemetryCollectorSnippetBundleRecord]:
        """Return SnippetBundle records in telemetry_collector where download_rate_teco >= threshold."""
        return [r for r in self._mat_teco_snippe_registry.values() if r.download_rate_teco >= min_download_rate]

    def export_snippet_bundle_snapshot_teco(self) -> str:
        """Serialize SnippetBundle telemetry_collector registry state as JSON snapshot."""
        mat_teco_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_teco_stage,
                "download_rate": r.download_rate_teco,
                "score": r.compute_snippet_bundle_score_teco(),
            }
            for r in self._mat_teco_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "telemetry_collector", "entity": "SnippetBundle", "rows": mat_teco_snippe_rows}, indent=2)

@dataclass
class MaterialsTelemetryCollectorSlideDeckRecord:
    """Performance Telemetry Collector record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_teco_stage: str = "DEPRECATED"
    version_num_teco: float = 3.2
    mat_teco_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "teco", "slide_deck"])
    mat_teco_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_teco(self, weight: float = 1.28) -> float:
        """Evaluate teco weighted version_num score for SlideDeck."""
        mat_teco_slide__raw = (self.version_num_teco * weight) + 2.2
        mat_teco_slide__clamped = max(1.0, min(154.0, mat_teco_slide__raw))
        return round(mat_teco_slide__clamped, 4)

    def validate_slide_deck_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck telemetry_collector invariants and version_num bounds [1.0, 154.0]."""
        mat_teco_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_teco_slide__issues.append("MAT-teco-04: missing slide_deck_id")
        if self.version_num_teco < 1.0 or self.version_num_teco > 154.0:
            mat_teco_slide__issues.append(f"MAT-teco-04: version_num={self.version_num_teco} outside [1.0, 154.0]")
        if self.materials_teco_stage not in MAT_TELEMETRY_COLLECTOR_STATES:
            mat_teco_slide__issues.append(f"MAT-teco-04: invalid stage {self.materials_teco_stage}")
        return len(mat_teco_slide__issues) == 0, mat_teco_slide__issues


class MaterialsTelemetryCollectorSlideDeckProcessor:
    """Performance Telemetry Collector processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 154
    MAT_SLIDE_DECK_FACTOR = 1.28

    def __init__(self):
        self._mat_teco_slide__registry: Dict[str, MaterialsTelemetryCollectorSlideDeckRecord] = {}
        self._mat_teco_slide__audit: List[str] = []

    def upsert_slide_deck_teco(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsTelemetryCollectorSlideDeckRecord:
        """Create or update SlideDeck record with version_num in telemetry_collector."""
        mat_teco_slide__rec = MaterialsTelemetryCollectorSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_teco_stage=stage,
            version_num_teco=float(value),
        )
        self._mat_teco_slide__registry[rec_id] = mat_teco_slide__rec
        self._mat_teco_slide__audit.append(f"MAT:teco:SlideDeck:{rec_id}={value:.2f}")
        return mat_teco_slide__rec

    def evaluate_slide_deck_cohort(self, mat_teco_slide__samples: List[float]) -> Dict[str, Any]:
        """Compute SlideDeck cohort dispersion and z-score outlier count."""
        if not mat_teco_slide__samples:
            return {"entity": "SlideDeck", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        mat_teco_slide__scaled = [round((v * self.MAT_SLIDE_DECK_FACTOR) + 2.2, 4) for v in mat_teco_slide__samples]
        mat_teco_slide__n = len(mat_teco_slide__scaled)
        mat_teco_slide__mean = sum(mat_teco_slide__scaled) / float(mat_teco_slide__n)
        mat_teco_slide__var = sum((x - mat_teco_slide__mean) ** 2 for x in mat_teco_slide__scaled) / float(mat_teco_slide__n)
        mat_teco_slide__std = math.sqrt(mat_teco_slide__var) or 1e-6
        mat_teco_slide__outliers = sum(1 for x in mat_teco_slide__scaled if abs(x - mat_teco_slide__mean) > 2.0 * mat_teco_slide__std)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "count": mat_teco_slide__n,
            "mean": round(mat_teco_slide__mean, 4),
            "std_dev": round(mat_teco_slide__std, 4),
            "outliers": mat_teco_slide__outliers,
        }

    def filter_slide_deck_above_teco(self, min_version_num: float = 11.5) -> List[MaterialsTelemetryCollectorSlideDeckRecord]:
        """Return SlideDeck records in telemetry_collector where version_num_teco >= threshold."""
        return [r for r in self._mat_teco_slide__registry.values() if r.version_num_teco >= min_version_num]

    def export_slide_deck_snapshot_teco(self) -> str:
        """Serialize SlideDeck telemetry_collector registry state as JSON snapshot."""
        mat_teco_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_teco_stage,
                "version_num": r.version_num_teco,
                "score": r.compute_slide_deck_score_teco(),
            }
            for r in self._mat_teco_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "telemetry_collector", "entity": "SlideDeck", "rows": mat_teco_slide__rows}, indent=2)

@dataclass
class MaterialsTelemetryCollectorDownloadQuotaRecord:
    """Performance Telemetry Collector record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_teco_stage: str = "UPLOADED"
    byte_size_teco: float = 13.0
    mat_teco_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "teco", "download_quota"])
    mat_teco_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_teco(self, weight: float = 1.45) -> float:
        """Evaluate teco weighted byte_size score for DownloadQuota."""
        mat_teco_downlo_raw = (self.byte_size_teco * weight) + 1.0
        mat_teco_downlo_clamped = max(12.0, min(183.0, mat_teco_downlo_raw))
        return round(mat_teco_downlo_clamped, 4)

    def validate_download_quota_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota telemetry_collector invariants and byte_size bounds [12.0, 183.0]."""
        mat_teco_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_teco_downlo_issues.append("MAT-teco-05: missing download_quota_id")
        if self.byte_size_teco < 12.0 or self.byte_size_teco > 183.0:
            mat_teco_downlo_issues.append(f"MAT-teco-05: byte_size={self.byte_size_teco} outside [12.0, 183.0]")
        if self.materials_teco_stage not in MAT_TELEMETRY_COLLECTOR_STATES:
            mat_teco_downlo_issues.append(f"MAT-teco-05: invalid stage {self.materials_teco_stage}")
        return len(mat_teco_downlo_issues) == 0, mat_teco_downlo_issues


class MaterialsTelemetryCollectorDownloadQuotaProcessor:
    """Performance Telemetry Collector processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 183
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.45

    def __init__(self):
        self._mat_teco_downlo_registry: Dict[str, MaterialsTelemetryCollectorDownloadQuotaRecord] = {}
        self._mat_teco_downlo_audit: List[str] = []

    def upsert_download_quota_teco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsTelemetryCollectorDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in telemetry_collector."""
        mat_teco_downlo_rec = MaterialsTelemetryCollectorDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_teco_stage=stage,
            byte_size_teco=float(value),
        )
        self._mat_teco_downlo_registry[rec_id] = mat_teco_downlo_rec
        self._mat_teco_downlo_audit.append(f"MAT:teco:DownloadQuota:{rec_id}={value:.2f}")
        return mat_teco_downlo_rec

    def smooth_download_quota_series(self, mat_teco_downlo_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over DownloadQuota byte_size time series."""
        if not mat_teco_downlo_series:
            return {"entity": "DownloadQuota", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        mat_teco_downlo_ema = mat_teco_downlo_series[0] * self.MAT_DOWNLOAD_QUOTA_FACTOR
        mat_teco_downlo_prev = mat_teco_downlo_ema
        for mat_teco_downlo_pt in mat_teco_downlo_series[1:]:
            mat_teco_downlo_prev = mat_teco_downlo_ema
            mat_teco_downlo_adj = (mat_teco_downlo_pt * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 1.0
            mat_teco_downlo_ema = (alpha * mat_teco_downlo_adj) + ((1.0 - alpha) * mat_teco_downlo_ema)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "ema": round(mat_teco_downlo_ema, 4),
            "slope": round(mat_teco_downlo_ema - mat_teco_downlo_prev, 4),
        }

    def filter_download_quota_above_teco(self, min_byte_size: float = 26.0) -> List[MaterialsTelemetryCollectorDownloadQuotaRecord]:
        """Return DownloadQuota records in telemetry_collector where byte_size_teco >= threshold."""
        return [r for r in self._mat_teco_downlo_registry.values() if r.byte_size_teco >= min_byte_size]

    def export_download_quota_snapshot_teco(self) -> str:
        """Serialize DownloadQuota telemetry_collector registry state as JSON snapshot."""
        mat_teco_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_teco_stage,
                "byte_size": r.byte_size_teco,
                "score": r.compute_download_quota_score_teco(),
            }
            for r in self._mat_teco_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "telemetry_collector", "entity": "DownloadQuota", "rows": mat_teco_downlo_rows}, indent=2)

@dataclass
class MaterialsTelemetryCollectorVersionTagRecord:
    """Performance Telemetry Collector record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_teco_stage: str = "INDEXED"
    checksum_ops_teco: float = 27.5
    mat_teco_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "teco", "version_tag"])
    mat_teco_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_teco(self, weight: float = 1.62) -> float:
        """Evaluate teco weighted checksum_ops score for VersionTag."""
        mat_teco_versio_raw = (self.checksum_ops_teco * weight) + 4.5
        mat_teco_versio_clamped = max(23.0, min(62.0, mat_teco_versio_raw))
        return round(mat_teco_versio_clamped, 4)

    def validate_version_tag_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag telemetry_collector invariants and checksum_ops bounds [23.0, 62.0]."""
        mat_teco_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_teco_versio_issues.append("MAT-teco-06: missing version_tag_id")
        if self.checksum_ops_teco < 23.0 or self.checksum_ops_teco > 62.0:
            mat_teco_versio_issues.append(f"MAT-teco-06: checksum_ops={self.checksum_ops_teco} outside [23.0, 62.0]")
        if self.materials_teco_stage not in MAT_TELEMETRY_COLLECTOR_STATES:
            mat_teco_versio_issues.append(f"MAT-teco-06: invalid stage {self.materials_teco_stage}")
        return len(mat_teco_versio_issues) == 0, mat_teco_versio_issues


class MaterialsTelemetryCollectorVersionTagProcessor:
    """Performance Telemetry Collector processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 62
    MAT_VERSION_TAG_FACTOR = 1.62

    def __init__(self):
        self._mat_teco_versio_registry: Dict[str, MaterialsTelemetryCollectorVersionTagRecord] = {}
        self._mat_teco_versio_audit: List[str] = []

    def upsert_version_tag_teco(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsTelemetryCollectorVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in telemetry_collector."""
        mat_teco_versio_rec = MaterialsTelemetryCollectorVersionTagRecord(
            version_tag_id=rec_id,
            materials_teco_stage=stage,
            checksum_ops_teco=float(value),
        )
        self._mat_teco_versio_registry[rec_id] = mat_teco_versio_rec
        self._mat_teco_versio_audit.append(f"MAT:teco:VersionTag:{rec_id}={value:.2f}")
        return mat_teco_versio_rec

    def quantiles_version_tag_band(self, mat_teco_versio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VersionTag checksum_ops."""
        if not mat_teco_versio_values:
            return {"entity": "VersionTag", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_teco_versio_sorted = sorted(round(v * self.MAT_VERSION_TAG_FACTOR + 4.5, 4) for v in mat_teco_versio_values)
        mat_teco_versio_k = len(mat_teco_versio_sorted) - 1
        mat_teco_versio_p25 = mat_teco_versio_sorted[int(0.25 * mat_teco_versio_k)]
        mat_teco_versio_p50 = mat_teco_versio_sorted[int(0.50 * mat_teco_versio_k)]
        mat_teco_versio_p90 = mat_teco_versio_sorted[int(0.90 * mat_teco_versio_k)]
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "p25": mat_teco_versio_p25,
            "p50": mat_teco_versio_p50,
            "p90": mat_teco_versio_p90,
        }

    def filter_version_tag_above_teco(self, min_checksum_ops: float = 40.5) -> List[MaterialsTelemetryCollectorVersionTagRecord]:
        """Return VersionTag records in telemetry_collector where checksum_ops_teco >= threshold."""
        return [r for r in self._mat_teco_versio_registry.values() if r.checksum_ops_teco >= min_checksum_ops]

    def export_version_tag_snapshot_teco(self) -> str:
        """Serialize VersionTag telemetry_collector registry state as JSON snapshot."""
        mat_teco_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_teco_stage,
                "checksum_ops": r.checksum_ops_teco,
                "score": r.compute_version_tag_score_teco(),
            }
            for r in self._mat_teco_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "telemetry_collector", "entity": "VersionTag", "rows": mat_teco_versio_rows}, indent=2)
