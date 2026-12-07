"""Enterprise LMS Code Runner: Distributed Cache Adapter.

Domain Code: CDR | Module: code_runner.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_CACHE_LAYER_VERSION = "2.6.0"
CDR_CACHE_LAYER_SEED = 200
CDR_CACHE_LAYER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_CACHE_LAYER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerCacheLayerDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.25
    peak_kb: float = 2.0
    pass_ratio: float = 30.0
    ast_nodes: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_cache_layer_200"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cdr_map(self) -> Dict[str, Any]:
        """Convert AstSandbox descriptor to canonical dictionary."""
        return {
            "code_runner_uid": self.code_runner_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "cpu_millis": self.cpu_millis,
            "peak_kb": self.peak_kb,
            "pass_ratio": self.pass_ratio,
            "ast_nodes": self.ast_nodes,
            "signature": self.signature_cdr(),
        }

class CodeRunnerCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Code Runner (CDR)."""

    def __init__(self, max_entries: int = 456, default_ttl: float = 140.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._code_runner_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_ast_sandbox(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store AstSandbox payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._code_runner_store:
            self._code_runner_store.move_to_end(key)
        self._code_runner_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._code_runner_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._code_runner_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_ast_sandbox(self, key: str, default: Any = None) -> Any:
        """Fetch cached AstSandbox entry if present and unexpired."""
        entry = self._code_runner_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._code_runner_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._code_runner_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_memory_limit_tag(self, tag: str) -> int:
        """Invalidate all MemoryLimit keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._code_runner_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_cdr(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "code_runner",
            "entries": len(self._code_runner_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class CodeRunnerCacheLayerAstSandboxRecord:
    """Distributed Cache Adapter record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_cala_stage: str = "PARSED"
    cpu_millis_cala: float = 4.6
    cdr_cala_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "cala", "ast_sandbox"])
    cdr_cala_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_cala(self, weight: float = 1.3) -> float:
        """Evaluate cala weighted cpu_millis score for AstSandbox."""
        cdr_cala_ast_sa_raw = (self.cpu_millis_cala * weight) + 3.6
        cdr_cala_ast_sa_clamped = max(1.0, min(100.0, cdr_cala_ast_sa_raw))
        return round(cdr_cala_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox cache_layer invariants and cpu_millis bounds [1.0, 100.0]."""
        cdr_cala_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_cala_ast_sa_issues.append("CDR-cala-01: missing ast_sandbox_id")
        if self.cpu_millis_cala < 1.0 or self.cpu_millis_cala > 100.0:
            cdr_cala_ast_sa_issues.append(f"CDR-cala-01: cpu_millis={self.cpu_millis_cala} outside [1.0, 100.0]")
        if self.code_runner_cala_stage not in CDR_CACHE_LAYER_STATES:
            cdr_cala_ast_sa_issues.append(f"CDR-cala-01: invalid stage {self.code_runner_cala_stage}")
        return len(cdr_cala_ast_sa_issues) == 0, cdr_cala_ast_sa_issues


class CodeRunnerCacheLayerAstSandboxProcessor:
    """Distributed Cache Adapter processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 100
    CDR_AST_SANDBOX_FACTOR = 1.3

    def __init__(self):
        self._cdr_cala_ast_sa_registry: Dict[str, CodeRunnerCacheLayerAstSandboxRecord] = {}
        self._cdr_cala_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_cala(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerCacheLayerAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in cache_layer."""
        cdr_cala_ast_sa_rec = CodeRunnerCacheLayerAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_cala_stage=stage,
            cpu_millis_cala=float(value),
        )
        self._cdr_cala_ast_sa_registry[rec_id] = cdr_cala_ast_sa_rec
        self._cdr_cala_ast_sa_audit.append(f"CDR:cala:AstSandbox:{rec_id}={value:.2f}")
        return cdr_cala_ast_sa_rec

    def quantiles_ast_sandbox_band(self, cdr_cala_ast_sa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstSandbox cpu_millis."""
        if not cdr_cala_ast_sa_values:
            return {"entity": "AstSandbox", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_cala_ast_sa_sorted = sorted(round(v * self.CDR_AST_SANDBOX_FACTOR + 3.6, 4) for v in cdr_cala_ast_sa_values)
        cdr_cala_ast_sa_k = len(cdr_cala_ast_sa_sorted) - 1
        cdr_cala_ast_sa_p25 = cdr_cala_ast_sa_sorted[int(0.25 * cdr_cala_ast_sa_k)]
        cdr_cala_ast_sa_p50 = cdr_cala_ast_sa_sorted[int(0.50 * cdr_cala_ast_sa_k)]
        cdr_cala_ast_sa_p90 = cdr_cala_ast_sa_sorted[int(0.90 * cdr_cala_ast_sa_k)]
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "p25": cdr_cala_ast_sa_p25,
            "p50": cdr_cala_ast_sa_p50,
            "p90": cdr_cala_ast_sa_p90,
        }

    def filter_ast_sandbox_above_cala(self, min_cpu_millis: float = 1.0) -> List[CodeRunnerCacheLayerAstSandboxRecord]:
        """Return AstSandbox records in cache_layer where cpu_millis_cala >= threshold."""
        return [r for r in self._cdr_cala_ast_sa_registry.values() if r.cpu_millis_cala >= min_cpu_millis]

    def export_ast_sandbox_snapshot_cala(self) -> str:
        """Serialize AstSandbox cache_layer registry state as JSON snapshot."""
        cdr_cala_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_cala_stage,
                "cpu_millis": r.cpu_millis_cala,
                "score": r.compute_ast_sandbox_score_cala(),
            }
            for r in self._cdr_cala_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "cache_layer", "entity": "AstSandbox", "rows": cdr_cala_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerCacheLayerMemoryLimitRecord:
    """Distributed Cache Adapter record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_cala_stage: str = "SANDBOXED"
    peak_kb_cala: float = 12.1
    cdr_cala_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "cala", "memory_limit"])
    cdr_cala_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_cala(self, weight: float = 1.47) -> float:
        """Evaluate cala weighted peak_kb score for MemoryLimit."""
        cdr_cala_memory_raw = (self.peak_kb_cala * weight) + 0.1
        cdr_cala_memory_clamped = max(12.0, min(129.0, cdr_cala_memory_raw))
        return round(cdr_cala_memory_clamped, 4)

    def validate_memory_limit_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit cache_layer invariants and peak_kb bounds [12.0, 129.0]."""
        cdr_cala_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_cala_memory_issues.append("CDR-cala-02: missing memory_limit_id")
        if self.peak_kb_cala < 12.0 or self.peak_kb_cala > 129.0:
            cdr_cala_memory_issues.append(f"CDR-cala-02: peak_kb={self.peak_kb_cala} outside [12.0, 129.0]")
        if self.code_runner_cala_stage not in CDR_CACHE_LAYER_STATES:
            cdr_cala_memory_issues.append(f"CDR-cala-02: invalid stage {self.code_runner_cala_stage}")
        return len(cdr_cala_memory_issues) == 0, cdr_cala_memory_issues


class CodeRunnerCacheLayerMemoryLimitProcessor:
    """Distributed Cache Adapter processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 129
    CDR_MEMORY_LIMIT_FACTOR = 1.47

    def __init__(self):
        self._cdr_cala_memory_registry: Dict[str, CodeRunnerCacheLayerMemoryLimitRecord] = {}
        self._cdr_cala_memory_audit: List[str] = []

    def upsert_memory_limit_cala(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerCacheLayerMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in cache_layer."""
        cdr_cala_memory_rec = CodeRunnerCacheLayerMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_cala_stage=stage,
            peak_kb_cala=float(value),
        )
        self._cdr_cala_memory_registry[rec_id] = cdr_cala_memory_rec
        self._cdr_cala_memory_audit.append(f"CDR:cala:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_cala_memory_rec

    def audit_memory_limit_drift(self, cdr_cala_memory_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MemoryLimit threshold drift and integrity digest."""
        cdr_cala_memory_breaches = [x for x in cdr_cala_memory_obs if x < 12.0 or x > 129.0]
        cdr_cala_memory_digest_src = f"CDR:cala:MemoryLimit:{len(cdr_cala_memory_obs)}:{len(cdr_cala_memory_breaches)}"
        cdr_cala_memory_digest = hashlib.sha256(cdr_cala_memory_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_cala_memory_ratio = round(len(cdr_cala_memory_breaches) / float(len(cdr_cala_memory_obs)), 4) if cdr_cala_memory_obs else 0.0
        return {
            "entity": "MemoryLimit",
            "total": len(cdr_cala_memory_obs),
            "breaches": len(cdr_cala_memory_breaches),
            "breach_ratio": cdr_cala_memory_ratio,
            "digest": cdr_cala_memory_digest,
        }

    def filter_memory_limit_above_cala(self, min_peak_kb: float = 15.5) -> List[CodeRunnerCacheLayerMemoryLimitRecord]:
        """Return MemoryLimit records in cache_layer where peak_kb_cala >= threshold."""
        return [r for r in self._cdr_cala_memory_registry.values() if r.peak_kb_cala >= min_peak_kb]

    def export_memory_limit_snapshot_cala(self) -> str:
        """Serialize MemoryLimit cache_layer registry state as JSON snapshot."""
        cdr_cala_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_cala_stage,
                "peak_kb": r.peak_kb_cala,
                "score": r.compute_memory_limit_score_cala(),
            }
            for r in self._cdr_cala_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "cache_layer", "entity": "MemoryLimit", "rows": cdr_cala_memory_rows}, indent=2)

@dataclass
class CodeRunnerCacheLayerTestHarnessRecord:
    """Distributed Cache Adapter record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_cala_stage: str = "EXECUTED"
    pass_ratio_cala: float = 24.3
    cdr_cala_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "cala", "test_harness"])
    cdr_cala_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_cala(self, weight: float = 1.64) -> float:
        """Evaluate cala weighted pass_ratio score for TestHarness."""
        cdr_cala_test_h_raw = (self.pass_ratio_cala * weight) + 1.3
        cdr_cala_test_h_clamped = max(23.0, min(158.0, cdr_cala_test_h_raw))
        return round(cdr_cala_test_h_clamped, 4)

    def validate_test_harness_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness cache_layer invariants and pass_ratio bounds [23.0, 158.0]."""
        cdr_cala_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_cala_test_h_issues.append("CDR-cala-03: missing test_harness_id")
        if self.pass_ratio_cala < 23.0 or self.pass_ratio_cala > 158.0:
            cdr_cala_test_h_issues.append(f"CDR-cala-03: pass_ratio={self.pass_ratio_cala} outside [23.0, 158.0]")
        if self.code_runner_cala_stage not in CDR_CACHE_LAYER_STATES:
            cdr_cala_test_h_issues.append(f"CDR-cala-03: invalid stage {self.code_runner_cala_stage}")
        return len(cdr_cala_test_h_issues) == 0, cdr_cala_test_h_issues


class CodeRunnerCacheLayerTestHarnessProcessor:
    """Distributed Cache Adapter processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 158
    CDR_TEST_HARNESS_FACTOR = 1.64

    def __init__(self):
        self._cdr_cala_test_h_registry: Dict[str, CodeRunnerCacheLayerTestHarnessRecord] = {}
        self._cdr_cala_test_h_audit: List[str] = []

    def upsert_test_harness_cala(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerCacheLayerTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in cache_layer."""
        cdr_cala_test_h_rec = CodeRunnerCacheLayerTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_cala_stage=stage,
            pass_ratio_cala=float(value),
        )
        self._cdr_cala_test_h_registry[rec_id] = cdr_cala_test_h_rec
        self._cdr_cala_test_h_audit.append(f"CDR:cala:TestHarness:{rec_id}={value:.2f}")
        return cdr_cala_test_h_rec

    def entropy_test_harness_buckets(self, cdr_cala_test_h_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for TestHarness."""
        if not cdr_cala_test_h_points:
            return {"entity": "TestHarness", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        cdr_cala_test_h_lo, cdr_cala_test_h_hi = min(cdr_cala_test_h_points), max(cdr_cala_test_h_points)
        cdr_cala_test_h_span = (cdr_cala_test_h_hi - cdr_cala_test_h_lo) or 1.0
        cdr_cala_test_h_hist = [0] * bins
        for cdr_cala_test_h_p in cdr_cala_test_h_points:
            cdr_cala_test_h_bi = min(bins - 1, int(((cdr_cala_test_h_p - cdr_cala_test_h_lo) / cdr_cala_test_h_span) * bins))
            cdr_cala_test_h_hist[cdr_cala_test_h_bi] += 1
        cdr_cala_test_h_tot = float(len(cdr_cala_test_h_points))
        cdr_cala_test_h_ent = -sum((c / cdr_cala_test_h_tot) * math.log2(c / cdr_cala_test_h_tot) for c in cdr_cala_test_h_hist if c > 0)
        return {
            "entity": "TestHarness",
            "bins": cdr_cala_test_h_hist,
            "entropy": round(cdr_cala_test_h_ent, 4),
        }

    def filter_test_harness_above_cala(self, min_pass_ratio: float = 30.0) -> List[CodeRunnerCacheLayerTestHarnessRecord]:
        """Return TestHarness records in cache_layer where pass_ratio_cala >= threshold."""
        return [r for r in self._cdr_cala_test_h_registry.values() if r.pass_ratio_cala >= min_pass_ratio]

    def export_test_harness_snapshot_cala(self) -> str:
        """Serialize TestHarness cache_layer registry state as JSON snapshot."""
        cdr_cala_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_cala_stage,
                "pass_ratio": r.pass_ratio_cala,
                "score": r.compute_test_harness_score_cala(),
            }
            for r in self._cdr_cala_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "cache_layer", "entity": "TestHarness", "rows": cdr_cala_test_h_rows}, indent=2)

@dataclass
class CodeRunnerCacheLayerStdoutCaptureRecord:
    """Distributed Cache Adapter record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_cala_stage: str = "GRADED"
    ast_nodes_cala: float = 11.5
    cdr_cala_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "cala", "stdout_capture"])
    cdr_cala_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_cala(self, weight: float = 1.81) -> float:
        """Evaluate cala weighted ast_nodes score for StdoutCapture."""
        cdr_cala_stdout_raw = (self.ast_nodes_cala * weight) + 2.5
        cdr_cala_stdout_clamped = max(9.0, min(187.0, cdr_cala_stdout_raw))
        return round(cdr_cala_stdout_clamped, 4)

    def validate_stdout_capture_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture cache_layer invariants and ast_nodes bounds [9.0, 187.0]."""
        cdr_cala_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_cala_stdout_issues.append("CDR-cala-04: missing stdout_capture_id")
        if self.ast_nodes_cala < 9.0 or self.ast_nodes_cala > 187.0:
            cdr_cala_stdout_issues.append(f"CDR-cala-04: ast_nodes={self.ast_nodes_cala} outside [9.0, 187.0]")
        if self.code_runner_cala_stage not in CDR_CACHE_LAYER_STATES:
            cdr_cala_stdout_issues.append(f"CDR-cala-04: invalid stage {self.code_runner_cala_stage}")
        return len(cdr_cala_stdout_issues) == 0, cdr_cala_stdout_issues


class CodeRunnerCacheLayerStdoutCaptureProcessor:
    """Distributed Cache Adapter processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 187
    CDR_STDOUT_CAPTURE_FACTOR = 1.81

    def __init__(self):
        self._cdr_cala_stdout_registry: Dict[str, CodeRunnerCacheLayerStdoutCaptureRecord] = {}
        self._cdr_cala_stdout_audit: List[str] = []

    def upsert_stdout_capture_cala(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerCacheLayerStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in cache_layer."""
        cdr_cala_stdout_rec = CodeRunnerCacheLayerStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_cala_stage=stage,
            ast_nodes_cala=float(value),
        )
        self._cdr_cala_stdout_registry[rec_id] = cdr_cala_stdout_rec
        self._cdr_cala_stdout_audit.append(f"CDR:cala:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_cala_stdout_rec

    def evaluate_stdout_capture_cohort(self, cdr_cala_stdout_samples: List[float]) -> Dict[str, Any]:
        """Compute StdoutCapture cohort dispersion and z-score outlier count."""
        if not cdr_cala_stdout_samples:
            return {"entity": "StdoutCapture", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_cala_stdout_scaled = [round((v * self.CDR_STDOUT_CAPTURE_FACTOR) + 2.5, 4) for v in cdr_cala_stdout_samples]
        cdr_cala_stdout_n = len(cdr_cala_stdout_scaled)
        cdr_cala_stdout_mean = sum(cdr_cala_stdout_scaled) / float(cdr_cala_stdout_n)
        cdr_cala_stdout_var = sum((x - cdr_cala_stdout_mean) ** 2 for x in cdr_cala_stdout_scaled) / float(cdr_cala_stdout_n)
        cdr_cala_stdout_std = math.sqrt(cdr_cala_stdout_var) or 1e-6
        cdr_cala_stdout_outliers = sum(1 for x in cdr_cala_stdout_scaled if abs(x - cdr_cala_stdout_mean) > 2.0 * cdr_cala_stdout_std)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "count": cdr_cala_stdout_n,
            "mean": round(cdr_cala_stdout_mean, 4),
            "std_dev": round(cdr_cala_stdout_std, 4),
            "outliers": cdr_cala_stdout_outliers,
        }

    def filter_stdout_capture_above_cala(self, min_ast_nodes: float = 19.5) -> List[CodeRunnerCacheLayerStdoutCaptureRecord]:
        """Return StdoutCapture records in cache_layer where ast_nodes_cala >= threshold."""
        return [r for r in self._cdr_cala_stdout_registry.values() if r.ast_nodes_cala >= min_ast_nodes]

    def export_stdout_capture_snapshot_cala(self) -> str:
        """Serialize StdoutCapture cache_layer registry state as JSON snapshot."""
        cdr_cala_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_cala_stage,
                "ast_nodes": r.ast_nodes_cala,
                "score": r.compute_stdout_capture_score_cala(),
            }
            for r in self._cdr_cala_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "cache_layer", "entity": "StdoutCapture", "rows": cdr_cala_stdout_rows}, indent=2)

@dataclass
class CodeRunnerCacheLayerRuntimeQuotaRecord:
    """Distributed Cache Adapter record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_cala_stage: str = "PARSED"
    cpu_millis_cala: float = 23.7
    cdr_cala_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "cala", "runtime_quota"])
    cdr_cala_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_cala(self, weight: float = 1.13) -> float:
        """Evaluate cala weighted cpu_millis score for RuntimeQuota."""
        cdr_cala_runtim_raw = (self.cpu_millis_cala * weight) + 3.7
        cdr_cala_runtim_clamped = max(20.0, min(66.0, cdr_cala_runtim_raw))
        return round(cdr_cala_runtim_clamped, 4)

    def validate_runtime_quota_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota cache_layer invariants and cpu_millis bounds [20.0, 66.0]."""
        cdr_cala_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_cala_runtim_issues.append("CDR-cala-05: missing runtime_quota_id")
        if self.cpu_millis_cala < 20.0 or self.cpu_millis_cala > 66.0:
            cdr_cala_runtim_issues.append(f"CDR-cala-05: cpu_millis={self.cpu_millis_cala} outside [20.0, 66.0]")
        if self.code_runner_cala_stage not in CDR_CACHE_LAYER_STATES:
            cdr_cala_runtim_issues.append(f"CDR-cala-05: invalid stage {self.code_runner_cala_stage}")
        return len(cdr_cala_runtim_issues) == 0, cdr_cala_runtim_issues


class CodeRunnerCacheLayerRuntimeQuotaProcessor:
    """Distributed Cache Adapter processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 66
    CDR_RUNTIME_QUOTA_FACTOR = 1.13

    def __init__(self):
        self._cdr_cala_runtim_registry: Dict[str, CodeRunnerCacheLayerRuntimeQuotaRecord] = {}
        self._cdr_cala_runtim_audit: List[str] = []

    def upsert_runtime_quota_cala(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerCacheLayerRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in cache_layer."""
        cdr_cala_runtim_rec = CodeRunnerCacheLayerRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_cala_stage=stage,
            cpu_millis_cala=float(value),
        )
        self._cdr_cala_runtim_registry[rec_id] = cdr_cala_runtim_rec
        self._cdr_cala_runtim_audit.append(f"CDR:cala:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_cala_runtim_rec

    def smooth_runtime_quota_series(self, cdr_cala_runtim_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over RuntimeQuota cpu_millis time series."""
        if not cdr_cala_runtim_series:
            return {"entity": "RuntimeQuota", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        cdr_cala_runtim_ema = cdr_cala_runtim_series[0] * self.CDR_RUNTIME_QUOTA_FACTOR
        cdr_cala_runtim_prev = cdr_cala_runtim_ema
        for cdr_cala_runtim_pt in cdr_cala_runtim_series[1:]:
            cdr_cala_runtim_prev = cdr_cala_runtim_ema
            cdr_cala_runtim_adj = (cdr_cala_runtim_pt * self.CDR_RUNTIME_QUOTA_FACTOR) + 3.7
            cdr_cala_runtim_ema = (alpha * cdr_cala_runtim_adj) + ((1.0 - alpha) * cdr_cala_runtim_ema)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "ema": round(cdr_cala_runtim_ema, 4),
            "slope": round(cdr_cala_runtim_ema - cdr_cala_runtim_prev, 4),
        }

    def filter_runtime_quota_above_cala(self, min_cpu_millis: float = 34.0) -> List[CodeRunnerCacheLayerRuntimeQuotaRecord]:
        """Return RuntimeQuota records in cache_layer where cpu_millis_cala >= threshold."""
        return [r for r in self._cdr_cala_runtim_registry.values() if r.cpu_millis_cala >= min_cpu_millis]

    def export_runtime_quota_snapshot_cala(self) -> str:
        """Serialize RuntimeQuota cache_layer registry state as JSON snapshot."""
        cdr_cala_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_cala_stage,
                "cpu_millis": r.cpu_millis_cala,
                "score": r.compute_runtime_quota_score_cala(),
            }
            for r in self._cdr_cala_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "cache_layer", "entity": "RuntimeQuota", "rows": cdr_cala_runtim_rows}, indent=2)

@dataclass
class CodeRunnerCacheLayerExitTraceRecord:
    """Distributed Cache Adapter record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_cala_stage: str = "SANDBOXED"
    peak_kb_cala: float = 6.2
    cdr_cala_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "cala", "exit_trace"])
    cdr_cala_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_cala(self, weight: float = 1.3) -> float:
        """Evaluate cala weighted peak_kb score for ExitTrace."""
        cdr_cala_exit_t_raw = (self.peak_kb_cala * weight) + 0.2
        cdr_cala_exit_t_clamped = max(6.0, min(95.0, cdr_cala_exit_t_raw))
        return round(cdr_cala_exit_t_clamped, 4)

    def validate_exit_trace_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace cache_layer invariants and peak_kb bounds [6.0, 95.0]."""
        cdr_cala_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_cala_exit_t_issues.append("CDR-cala-06: missing exit_trace_id")
        if self.peak_kb_cala < 6.0 or self.peak_kb_cala > 95.0:
            cdr_cala_exit_t_issues.append(f"CDR-cala-06: peak_kb={self.peak_kb_cala} outside [6.0, 95.0]")
        if self.code_runner_cala_stage not in CDR_CACHE_LAYER_STATES:
            cdr_cala_exit_t_issues.append(f"CDR-cala-06: invalid stage {self.code_runner_cala_stage}")
        return len(cdr_cala_exit_t_issues) == 0, cdr_cala_exit_t_issues


class CodeRunnerCacheLayerExitTraceProcessor:
    """Distributed Cache Adapter processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 95
    CDR_EXIT_TRACE_FACTOR = 1.3

    def __init__(self):
        self._cdr_cala_exit_t_registry: Dict[str, CodeRunnerCacheLayerExitTraceRecord] = {}
        self._cdr_cala_exit_t_audit: List[str] = []

    def upsert_exit_trace_cala(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerCacheLayerExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in cache_layer."""
        cdr_cala_exit_t_rec = CodeRunnerCacheLayerExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_cala_stage=stage,
            peak_kb_cala=float(value),
        )
        self._cdr_cala_exit_t_registry[rec_id] = cdr_cala_exit_t_rec
        self._cdr_cala_exit_t_audit.append(f"CDR:cala:ExitTrace:{rec_id}={value:.2f}")
        return cdr_cala_exit_t_rec

    def quantiles_exit_trace_band(self, cdr_cala_exit_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitTrace peak_kb."""
        if not cdr_cala_exit_t_values:
            return {"entity": "ExitTrace", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_cala_exit_t_sorted = sorted(round(v * self.CDR_EXIT_TRACE_FACTOR + 0.2, 4) for v in cdr_cala_exit_t_values)
        cdr_cala_exit_t_k = len(cdr_cala_exit_t_sorted) - 1
        cdr_cala_exit_t_p25 = cdr_cala_exit_t_sorted[int(0.25 * cdr_cala_exit_t_k)]
        cdr_cala_exit_t_p50 = cdr_cala_exit_t_sorted[int(0.50 * cdr_cala_exit_t_k)]
        cdr_cala_exit_t_p90 = cdr_cala_exit_t_sorted[int(0.90 * cdr_cala_exit_t_k)]
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "p25": cdr_cala_exit_t_p25,
            "p50": cdr_cala_exit_t_p50,
            "p90": cdr_cala_exit_t_p90,
        }

    def filter_exit_trace_above_cala(self, min_peak_kb: float = 23.5) -> List[CodeRunnerCacheLayerExitTraceRecord]:
        """Return ExitTrace records in cache_layer where peak_kb_cala >= threshold."""
        return [r for r in self._cdr_cala_exit_t_registry.values() if r.peak_kb_cala >= min_peak_kb]

    def export_exit_trace_snapshot_cala(self) -> str:
        """Serialize ExitTrace cache_layer registry state as JSON snapshot."""
        cdr_cala_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_cala_stage,
                "peak_kb": r.peak_kb_cala,
                "score": r.compute_exit_trace_score_cala(),
            }
            for r in self._cdr_cala_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "cache_layer", "entity": "ExitTrace", "rows": cdr_cala_exit_t_rows}, indent=2)
