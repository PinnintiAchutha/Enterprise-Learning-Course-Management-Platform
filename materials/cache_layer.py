"""Enterprise LMS Materials: Distributed Cache Adapter.

Domain Code: MAT | Module: materials.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_CACHE_LAYER_VERSION = "2.6.2"
MAT_CACHE_LAYER_SEED = 282
MAT_CACHE_LAYER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_CACHE_LAYER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsCacheLayerDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.57
    checksum_ops: float = 1.6
    download_rate: float = 22.0
    version_num: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_cache_layer_282"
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

class MaterialsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Materials (MAT)."""

    def __init__(self, max_entries: int = 538, default_ttl: float = 222.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._materials_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_study_packet(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store StudyPacket payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._materials_store:
            self._materials_store.move_to_end(key)
        self._materials_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._materials_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._materials_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_study_packet(self, key: str, default: Any = None) -> Any:
        """Fetch cached StudyPacket entry if present and unexpired."""
        entry = self._materials_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._materials_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._materials_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_asset_checksum_tag(self, tag: str) -> int:
        """Invalidate all AssetChecksum keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._materials_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_mat(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "materials",
            "entries": len(self._materials_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class MaterialsCacheLayerStudyPacketRecord:
    """Distributed Cache Adapter record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_cala_stage: str = "UPLOADED"
    byte_size_cala: float = 8.0
    mat_cala_study__tags: List[str] = field(default_factory=lambda: ["MAT", "cala", "study_packet"])
    mat_cala_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_cala(self, weight: float = 1.27) -> float:
        """Evaluate cala weighted byte_size score for StudyPacket."""
        mat_cala_study__raw = (self.byte_size_cala * weight) + 0.0
        mat_cala_study__clamped = max(8.0, min(182.0, mat_cala_study__raw))
        return round(mat_cala_study__clamped, 4)

    def validate_study_packet_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket cache_layer invariants and byte_size bounds [8.0, 182.0]."""
        mat_cala_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_cala_study__issues.append("MAT-cala-01: missing study_packet_id")
        if self.byte_size_cala < 8.0 or self.byte_size_cala > 182.0:
            mat_cala_study__issues.append(f"MAT-cala-01: byte_size={self.byte_size_cala} outside [8.0, 182.0]")
        if self.materials_cala_stage not in MAT_CACHE_LAYER_STATES:
            mat_cala_study__issues.append(f"MAT-cala-01: invalid stage {self.materials_cala_stage}")
        return len(mat_cala_study__issues) == 0, mat_cala_study__issues


class MaterialsCacheLayerStudyPacketProcessor:
    """Distributed Cache Adapter processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 182
    MAT_STUDY_PACKET_FACTOR = 1.27

    def __init__(self):
        self._mat_cala_study__registry: Dict[str, MaterialsCacheLayerStudyPacketRecord] = {}
        self._mat_cala_study__audit: List[str] = []

    def upsert_study_packet_cala(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsCacheLayerStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in cache_layer."""
        mat_cala_study__rec = MaterialsCacheLayerStudyPacketRecord(
            study_packet_id=rec_id,
            materials_cala_stage=stage,
            byte_size_cala=float(value),
        )
        self._mat_cala_study__registry[rec_id] = mat_cala_study__rec
        self._mat_cala_study__audit.append(f"MAT:cala:StudyPacket:{rec_id}={value:.2f}")
        return mat_cala_study__rec

    def quantiles_study_packet_band(self, mat_cala_study__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StudyPacket byte_size."""
        if not mat_cala_study__values:
            return {"entity": "StudyPacket", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_cala_study__sorted = sorted(round(v * self.MAT_STUDY_PACKET_FACTOR + 0.0, 4) for v in mat_cala_study__values)
        mat_cala_study__k = len(mat_cala_study__sorted) - 1
        mat_cala_study__p25 = mat_cala_study__sorted[int(0.25 * mat_cala_study__k)]
        mat_cala_study__p50 = mat_cala_study__sorted[int(0.50 * mat_cala_study__k)]
        mat_cala_study__p90 = mat_cala_study__sorted[int(0.90 * mat_cala_study__k)]
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "p25": mat_cala_study__p25,
            "p50": mat_cala_study__p50,
            "p90": mat_cala_study__p90,
        }

    def filter_study_packet_above_cala(self, min_byte_size: float = 8.0) -> List[MaterialsCacheLayerStudyPacketRecord]:
        """Return StudyPacket records in cache_layer where byte_size_cala >= threshold."""
        return [r for r in self._mat_cala_study__registry.values() if r.byte_size_cala >= min_byte_size]

    def export_study_packet_snapshot_cala(self) -> str:
        """Serialize StudyPacket cache_layer registry state as JSON snapshot."""
        mat_cala_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_cala_stage,
                "byte_size": r.byte_size_cala,
                "score": r.compute_study_packet_score_cala(),
            }
            for r in self._mat_cala_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "cache_layer", "entity": "StudyPacket", "rows": mat_cala_study__rows}, indent=2)

@dataclass
class MaterialsCacheLayerAssetChecksumRecord:
    """Distributed Cache Adapter record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_cala_stage: str = "INDEXED"
    checksum_ops_cala: float = 19.0
    mat_cala_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "cala", "asset_checksum"])
    mat_cala_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_cala(self, weight: float = 1.44) -> float:
        """Evaluate cala weighted checksum_ops score for AssetChecksum."""
        mat_cala_asset__raw = (self.checksum_ops_cala * weight) + 0.0
        mat_cala_asset__clamped = max(19.0, min(61.0, mat_cala_asset__raw))
        return round(mat_cala_asset__clamped, 4)

    def validate_asset_checksum_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum cache_layer invariants and checksum_ops bounds [19.0, 61.0]."""
        mat_cala_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_cala_asset__issues.append("MAT-cala-02: missing asset_checksum_id")
        if self.checksum_ops_cala < 19.0 or self.checksum_ops_cala > 61.0:
            mat_cala_asset__issues.append(f"MAT-cala-02: checksum_ops={self.checksum_ops_cala} outside [19.0, 61.0]")
        if self.materials_cala_stage not in MAT_CACHE_LAYER_STATES:
            mat_cala_asset__issues.append(f"MAT-cala-02: invalid stage {self.materials_cala_stage}")
        return len(mat_cala_asset__issues) == 0, mat_cala_asset__issues


class MaterialsCacheLayerAssetChecksumProcessor:
    """Distributed Cache Adapter processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 61
    MAT_ASSET_CHECKSUM_FACTOR = 1.44

    def __init__(self):
        self._mat_cala_asset__registry: Dict[str, MaterialsCacheLayerAssetChecksumRecord] = {}
        self._mat_cala_asset__audit: List[str] = []

    def upsert_asset_checksum_cala(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsCacheLayerAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in cache_layer."""
        mat_cala_asset__rec = MaterialsCacheLayerAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_cala_stage=stage,
            checksum_ops_cala=float(value),
        )
        self._mat_cala_asset__registry[rec_id] = mat_cala_asset__rec
        self._mat_cala_asset__audit.append(f"MAT:cala:AssetChecksum:{rec_id}={value:.2f}")
        return mat_cala_asset__rec

    def audit_asset_checksum_drift(self, mat_cala_asset__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AssetChecksum threshold drift and integrity digest."""
        mat_cala_asset__breaches = [x for x in mat_cala_asset__obs if x < 19.0 or x > 61.0]
        mat_cala_asset__digest_src = f"MAT:cala:AssetChecksum:{len(mat_cala_asset__obs)}:{len(mat_cala_asset__breaches)}"
        mat_cala_asset__digest = hashlib.sha256(mat_cala_asset__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_cala_asset__ratio = round(len(mat_cala_asset__breaches) / float(len(mat_cala_asset__obs)), 4) if mat_cala_asset__obs else 0.0
        return {
            "entity": "AssetChecksum",
            "total": len(mat_cala_asset__obs),
            "breaches": len(mat_cala_asset__breaches),
            "breach_ratio": mat_cala_asset__ratio,
            "digest": mat_cala_asset__digest,
        }

    def filter_asset_checksum_above_cala(self, min_checksum_ops: float = 22.5) -> List[MaterialsCacheLayerAssetChecksumRecord]:
        """Return AssetChecksum records in cache_layer where checksum_ops_cala >= threshold."""
        return [r for r in self._mat_cala_asset__registry.values() if r.checksum_ops_cala >= min_checksum_ops]

    def export_asset_checksum_snapshot_cala(self) -> str:
        """Serialize AssetChecksum cache_layer registry state as JSON snapshot."""
        mat_cala_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_cala_stage,
                "checksum_ops": r.checksum_ops_cala,
                "score": r.compute_asset_checksum_score_cala(),
            }
            for r in self._mat_cala_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "cache_layer", "entity": "AssetChecksum", "rows": mat_cala_asset__rows}, indent=2)

@dataclass
class MaterialsCacheLayerSnippetBundleRecord:
    """Distributed Cache Adapter record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_cala_stage: str = "SHARED"
    download_rate_cala: float = 5.0
    mat_cala_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "cala", "snippet_bundle"])
    mat_cala_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_cala(self, weight: float = 1.61) -> float:
        """Evaluate cala weighted download_rate score for SnippetBundle."""
        mat_cala_snippe_raw = (self.download_rate_cala * weight) + 0.0
        mat_cala_snippe_clamped = max(5.0, min(90.0, mat_cala_snippe_raw))
        return round(mat_cala_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle cache_layer invariants and download_rate bounds [5.0, 90.0]."""
        mat_cala_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_cala_snippe_issues.append("MAT-cala-03: missing snippet_bundle_id")
        if self.download_rate_cala < 5.0 or self.download_rate_cala > 90.0:
            mat_cala_snippe_issues.append(f"MAT-cala-03: download_rate={self.download_rate_cala} outside [5.0, 90.0]")
        if self.materials_cala_stage not in MAT_CACHE_LAYER_STATES:
            mat_cala_snippe_issues.append(f"MAT-cala-03: invalid stage {self.materials_cala_stage}")
        return len(mat_cala_snippe_issues) == 0, mat_cala_snippe_issues


class MaterialsCacheLayerSnippetBundleProcessor:
    """Distributed Cache Adapter processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 90
    MAT_SNIPPET_BUNDLE_FACTOR = 1.61

    def __init__(self):
        self._mat_cala_snippe_registry: Dict[str, MaterialsCacheLayerSnippetBundleRecord] = {}
        self._mat_cala_snippe_audit: List[str] = []

    def upsert_snippet_bundle_cala(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsCacheLayerSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in cache_layer."""
        mat_cala_snippe_rec = MaterialsCacheLayerSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_cala_stage=stage,
            download_rate_cala=float(value),
        )
        self._mat_cala_snippe_registry[rec_id] = mat_cala_snippe_rec
        self._mat_cala_snippe_audit.append(f"MAT:cala:SnippetBundle:{rec_id}={value:.2f}")
        return mat_cala_snippe_rec

    def entropy_snippet_bundle_buckets(self, mat_cala_snippe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SnippetBundle."""
        if not mat_cala_snippe_points:
            return {"entity": "SnippetBundle", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        mat_cala_snippe_lo, mat_cala_snippe_hi = min(mat_cala_snippe_points), max(mat_cala_snippe_points)
        mat_cala_snippe_span = (mat_cala_snippe_hi - mat_cala_snippe_lo) or 1.0
        mat_cala_snippe_hist = [0] * bins
        for mat_cala_snippe_p in mat_cala_snippe_points:
            mat_cala_snippe_bi = min(bins - 1, int(((mat_cala_snippe_p - mat_cala_snippe_lo) / mat_cala_snippe_span) * bins))
            mat_cala_snippe_hist[mat_cala_snippe_bi] += 1
        mat_cala_snippe_tot = float(len(mat_cala_snippe_points))
        mat_cala_snippe_ent = -sum((c / mat_cala_snippe_tot) * math.log2(c / mat_cala_snippe_tot) for c in mat_cala_snippe_hist if c > 0)
        return {
            "entity": "SnippetBundle",
            "bins": mat_cala_snippe_hist,
            "entropy": round(mat_cala_snippe_ent, 4),
        }

    def filter_snippet_bundle_above_cala(self, min_download_rate: float = 12.0) -> List[MaterialsCacheLayerSnippetBundleRecord]:
        """Return SnippetBundle records in cache_layer where download_rate_cala >= threshold."""
        return [r for r in self._mat_cala_snippe_registry.values() if r.download_rate_cala >= min_download_rate]

    def export_snippet_bundle_snapshot_cala(self) -> str:
        """Serialize SnippetBundle cache_layer registry state as JSON snapshot."""
        mat_cala_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_cala_stage,
                "download_rate": r.download_rate_cala,
                "score": r.compute_snippet_bundle_score_cala(),
            }
            for r in self._mat_cala_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "cache_layer", "entity": "SnippetBundle", "rows": mat_cala_snippe_rows}, indent=2)

@dataclass
class MaterialsCacheLayerSlideDeckRecord:
    """Distributed Cache Adapter record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_cala_stage: str = "DEPRECATED"
    version_num_cala: float = 16.0
    mat_cala_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "cala", "slide_deck"])
    mat_cala_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_cala(self, weight: float = 1.78) -> float:
        """Evaluate cala weighted version_num score for SlideDeck."""
        mat_cala_slide__raw = (self.version_num_cala * weight) + 0.0
        mat_cala_slide__clamped = max(16.0, min(119.0, mat_cala_slide__raw))
        return round(mat_cala_slide__clamped, 4)

    def validate_slide_deck_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck cache_layer invariants and version_num bounds [16.0, 119.0]."""
        mat_cala_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_cala_slide__issues.append("MAT-cala-04: missing slide_deck_id")
        if self.version_num_cala < 16.0 or self.version_num_cala > 119.0:
            mat_cala_slide__issues.append(f"MAT-cala-04: version_num={self.version_num_cala} outside [16.0, 119.0]")
        if self.materials_cala_stage not in MAT_CACHE_LAYER_STATES:
            mat_cala_slide__issues.append(f"MAT-cala-04: invalid stage {self.materials_cala_stage}")
        return len(mat_cala_slide__issues) == 0, mat_cala_slide__issues


class MaterialsCacheLayerSlideDeckProcessor:
    """Distributed Cache Adapter processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 119
    MAT_SLIDE_DECK_FACTOR = 1.78

    def __init__(self):
        self._mat_cala_slide__registry: Dict[str, MaterialsCacheLayerSlideDeckRecord] = {}
        self._mat_cala_slide__audit: List[str] = []

    def upsert_slide_deck_cala(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsCacheLayerSlideDeckRecord:
        """Create or update SlideDeck record with version_num in cache_layer."""
        mat_cala_slide__rec = MaterialsCacheLayerSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_cala_stage=stage,
            version_num_cala=float(value),
        )
        self._mat_cala_slide__registry[rec_id] = mat_cala_slide__rec
        self._mat_cala_slide__audit.append(f"MAT:cala:SlideDeck:{rec_id}={value:.2f}")
        return mat_cala_slide__rec

    def evaluate_slide_deck_cohort(self, mat_cala_slide__samples: List[float]) -> Dict[str, Any]:
        """Compute SlideDeck cohort dispersion and z-score outlier count."""
        if not mat_cala_slide__samples:
            return {"entity": "SlideDeck", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        mat_cala_slide__scaled = [round((v * self.MAT_SLIDE_DECK_FACTOR) + 0.0, 4) for v in mat_cala_slide__samples]
        mat_cala_slide__n = len(mat_cala_slide__scaled)
        mat_cala_slide__mean = sum(mat_cala_slide__scaled) / float(mat_cala_slide__n)
        mat_cala_slide__var = sum((x - mat_cala_slide__mean) ** 2 for x in mat_cala_slide__scaled) / float(mat_cala_slide__n)
        mat_cala_slide__std = math.sqrt(mat_cala_slide__var) or 1e-6
        mat_cala_slide__outliers = sum(1 for x in mat_cala_slide__scaled if abs(x - mat_cala_slide__mean) > 2.0 * mat_cala_slide__std)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "count": mat_cala_slide__n,
            "mean": round(mat_cala_slide__mean, 4),
            "std_dev": round(mat_cala_slide__std, 4),
            "outliers": mat_cala_slide__outliers,
        }

    def filter_slide_deck_above_cala(self, min_version_num: float = 26.5) -> List[MaterialsCacheLayerSlideDeckRecord]:
        """Return SlideDeck records in cache_layer where version_num_cala >= threshold."""
        return [r for r in self._mat_cala_slide__registry.values() if r.version_num_cala >= min_version_num]

    def export_slide_deck_snapshot_cala(self) -> str:
        """Serialize SlideDeck cache_layer registry state as JSON snapshot."""
        mat_cala_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_cala_stage,
                "version_num": r.version_num_cala,
                "score": r.compute_slide_deck_score_cala(),
            }
            for r in self._mat_cala_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "cache_layer", "entity": "SlideDeck", "rows": mat_cala_slide__rows}, indent=2)

@dataclass
class MaterialsCacheLayerDownloadQuotaRecord:
    """Distributed Cache Adapter record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_cala_stage: str = "UPLOADED"
    byte_size_cala: float = 2.0
    mat_cala_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "cala", "download_quota"])
    mat_cala_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_cala(self, weight: float = 1.1) -> float:
        """Evaluate cala weighted byte_size score for DownloadQuota."""
        mat_cala_downlo_raw = (self.byte_size_cala * weight) + 0.0
        mat_cala_downlo_clamped = max(2.0, min(148.0, mat_cala_downlo_raw))
        return round(mat_cala_downlo_clamped, 4)

    def validate_download_quota_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota cache_layer invariants and byte_size bounds [2.0, 148.0]."""
        mat_cala_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_cala_downlo_issues.append("MAT-cala-05: missing download_quota_id")
        if self.byte_size_cala < 2.0 or self.byte_size_cala > 148.0:
            mat_cala_downlo_issues.append(f"MAT-cala-05: byte_size={self.byte_size_cala} outside [2.0, 148.0]")
        if self.materials_cala_stage not in MAT_CACHE_LAYER_STATES:
            mat_cala_downlo_issues.append(f"MAT-cala-05: invalid stage {self.materials_cala_stage}")
        return len(mat_cala_downlo_issues) == 0, mat_cala_downlo_issues


class MaterialsCacheLayerDownloadQuotaProcessor:
    """Distributed Cache Adapter processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 148
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.1

    def __init__(self):
        self._mat_cala_downlo_registry: Dict[str, MaterialsCacheLayerDownloadQuotaRecord] = {}
        self._mat_cala_downlo_audit: List[str] = []

    def upsert_download_quota_cala(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsCacheLayerDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in cache_layer."""
        mat_cala_downlo_rec = MaterialsCacheLayerDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_cala_stage=stage,
            byte_size_cala=float(value),
        )
        self._mat_cala_downlo_registry[rec_id] = mat_cala_downlo_rec
        self._mat_cala_downlo_audit.append(f"MAT:cala:DownloadQuota:{rec_id}={value:.2f}")
        return mat_cala_downlo_rec

    def smooth_download_quota_series(self, mat_cala_downlo_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over DownloadQuota byte_size time series."""
        if not mat_cala_downlo_series:
            return {"entity": "DownloadQuota", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        mat_cala_downlo_ema = mat_cala_downlo_series[0] * self.MAT_DOWNLOAD_QUOTA_FACTOR
        mat_cala_downlo_prev = mat_cala_downlo_ema
        for mat_cala_downlo_pt in mat_cala_downlo_series[1:]:
            mat_cala_downlo_prev = mat_cala_downlo_ema
            mat_cala_downlo_adj = (mat_cala_downlo_pt * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 0.0
            mat_cala_downlo_ema = (alpha * mat_cala_downlo_adj) + ((1.0 - alpha) * mat_cala_downlo_ema)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "ema": round(mat_cala_downlo_ema, 4),
            "slope": round(mat_cala_downlo_ema - mat_cala_downlo_prev, 4),
        }

    def filter_download_quota_above_cala(self, min_byte_size: float = 16.0) -> List[MaterialsCacheLayerDownloadQuotaRecord]:
        """Return DownloadQuota records in cache_layer where byte_size_cala >= threshold."""
        return [r for r in self._mat_cala_downlo_registry.values() if r.byte_size_cala >= min_byte_size]

    def export_download_quota_snapshot_cala(self) -> str:
        """Serialize DownloadQuota cache_layer registry state as JSON snapshot."""
        mat_cala_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_cala_stage,
                "byte_size": r.byte_size_cala,
                "score": r.compute_download_quota_score_cala(),
            }
            for r in self._mat_cala_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "cache_layer", "entity": "DownloadQuota", "rows": mat_cala_downlo_rows}, indent=2)

@dataclass
class MaterialsCacheLayerVersionTagRecord:
    """Distributed Cache Adapter record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_cala_stage: str = "INDEXED"
    checksum_ops_cala: float = 13.0
    mat_cala_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "cala", "version_tag"])
    mat_cala_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_cala(self, weight: float = 1.27) -> float:
        """Evaluate cala weighted checksum_ops score for VersionTag."""
        mat_cala_versio_raw = (self.checksum_ops_cala * weight) + 0.0
        mat_cala_versio_clamped = max(13.0, min(177.0, mat_cala_versio_raw))
        return round(mat_cala_versio_clamped, 4)

    def validate_version_tag_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag cache_layer invariants and checksum_ops bounds [13.0, 177.0]."""
        mat_cala_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_cala_versio_issues.append("MAT-cala-06: missing version_tag_id")
        if self.checksum_ops_cala < 13.0 or self.checksum_ops_cala > 177.0:
            mat_cala_versio_issues.append(f"MAT-cala-06: checksum_ops={self.checksum_ops_cala} outside [13.0, 177.0]")
        if self.materials_cala_stage not in MAT_CACHE_LAYER_STATES:
            mat_cala_versio_issues.append(f"MAT-cala-06: invalid stage {self.materials_cala_stage}")
        return len(mat_cala_versio_issues) == 0, mat_cala_versio_issues


class MaterialsCacheLayerVersionTagProcessor:
    """Distributed Cache Adapter processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 177
    MAT_VERSION_TAG_FACTOR = 1.27

    def __init__(self):
        self._mat_cala_versio_registry: Dict[str, MaterialsCacheLayerVersionTagRecord] = {}
        self._mat_cala_versio_audit: List[str] = []

    def upsert_version_tag_cala(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsCacheLayerVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in cache_layer."""
        mat_cala_versio_rec = MaterialsCacheLayerVersionTagRecord(
            version_tag_id=rec_id,
            materials_cala_stage=stage,
            checksum_ops_cala=float(value),
        )
        self._mat_cala_versio_registry[rec_id] = mat_cala_versio_rec
        self._mat_cala_versio_audit.append(f"MAT:cala:VersionTag:{rec_id}={value:.2f}")
        return mat_cala_versio_rec

    def quantiles_version_tag_band(self, mat_cala_versio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VersionTag checksum_ops."""
        if not mat_cala_versio_values:
            return {"entity": "VersionTag", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_cala_versio_sorted = sorted(round(v * self.MAT_VERSION_TAG_FACTOR + 0.0, 4) for v in mat_cala_versio_values)
        mat_cala_versio_k = len(mat_cala_versio_sorted) - 1
        mat_cala_versio_p25 = mat_cala_versio_sorted[int(0.25 * mat_cala_versio_k)]
        mat_cala_versio_p50 = mat_cala_versio_sorted[int(0.50 * mat_cala_versio_k)]
        mat_cala_versio_p90 = mat_cala_versio_sorted[int(0.90 * mat_cala_versio_k)]
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "p25": mat_cala_versio_p25,
            "p50": mat_cala_versio_p50,
            "p90": mat_cala_versio_p90,
        }

    def filter_version_tag_above_cala(self, min_checksum_ops: float = 30.5) -> List[MaterialsCacheLayerVersionTagRecord]:
        """Return VersionTag records in cache_layer where checksum_ops_cala >= threshold."""
        return [r for r in self._mat_cala_versio_registry.values() if r.checksum_ops_cala >= min_checksum_ops]

    def export_version_tag_snapshot_cala(self) -> str:
        """Serialize VersionTag cache_layer registry state as JSON snapshot."""
        mat_cala_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_cala_stage,
                "checksum_ops": r.checksum_ops_cala,
                "score": r.compute_version_tag_score_cala(),
            }
            for r in self._mat_cala_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "cache_layer", "entity": "VersionTag", "rows": mat_cala_versio_rows}, indent=2)
