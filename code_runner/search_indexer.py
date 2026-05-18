"""Enterprise LMS Code Runner: Full-Text Search Indexer.

Domain Code: CDR | Module: code_runner.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_SEARCH_INDEXER_VERSION = "2.6.6"
CDR_SEARCH_INDEXER_SEED = 256
CDR_SEARCH_INDEXER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_SEARCH_INDEXER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerSearchIndexerDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.31
    peak_kb: float = 1.8
    pass_ratio: float = 86.0
    ast_nodes: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_search_indexer_256"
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

class CodeRunnerSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Code Runner (CDR)."""

    def __init__(self):
        self._code_runner_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_cdr(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_ast_sandbox(self, doc_id: str, text: str) -> int:
        """Index AstSandbox document text into inverted postings."""
        tokens = self._tokenize_cdr(text)
        self._code_runner_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_memory_limit(self, query: str, limit: int = 11) -> List[Tuple[str, float]]:
        """Rank matching MemoryLimit documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_cdr(query)
        n_docs = len(self._code_runner_docs)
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
class CodeRunnerSearchIndexerAstSandboxRecord:
    """Full-Text Search Indexer record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_sein_stage: str = "PARSED"
    cpu_millis_sein: float = 8.6
    cdr_sein_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "ast_sandbox"])
    cdr_sein_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted cpu_millis score for AstSandbox."""
        cdr_sein_ast_sa_raw = (self.cpu_millis_sein * weight) + 1.6
        cdr_sein_ast_sa_clamped = max(7.0, min(156.0, cdr_sein_ast_sa_raw))
        return round(cdr_sein_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox search_indexer invariants and cpu_millis bounds [7.0, 156.0]."""
        cdr_sein_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_sein_ast_sa_issues.append("CDR-sein-01: missing ast_sandbox_id")
        if self.cpu_millis_sein < 7.0 or self.cpu_millis_sein > 156.0:
            cdr_sein_ast_sa_issues.append(f"CDR-sein-01: cpu_millis={self.cpu_millis_sein} outside [7.0, 156.0]")
        if self.code_runner_sein_stage not in CDR_SEARCH_INDEXER_STATES:
            cdr_sein_ast_sa_issues.append(f"CDR-sein-01: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_ast_sa_issues) == 0, cdr_sein_ast_sa_issues


class CodeRunnerSearchIndexerAstSandboxProcessor:
    """Full-Text Search Indexer processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 156
    CDR_AST_SANDBOX_FACTOR = 1.01

    def __init__(self):
        self._cdr_sein_ast_sa_registry: Dict[str, CodeRunnerSearchIndexerAstSandboxRecord] = {}
        self._cdr_sein_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_sein(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerSearchIndexerAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in search_indexer."""
        cdr_sein_ast_sa_rec = CodeRunnerSearchIndexerAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_sein_stage=stage,
            cpu_millis_sein=float(value),
        )
        self._cdr_sein_ast_sa_registry[rec_id] = cdr_sein_ast_sa_rec
        self._cdr_sein_ast_sa_audit.append(f"CDR:sein:AstSandbox:{rec_id}={value:.2f}")
        return cdr_sein_ast_sa_rec

    def evaluate_ast_sandbox_cohort(self, cdr_sein_ast_sa_samples: List[float]) -> Dict[str, Any]:
        """Compute AstSandbox cohort dispersion and z-score outlier count."""
        if not cdr_sein_ast_sa_samples:
            return {"entity": "AstSandbox", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_sein_ast_sa_scaled = [round((v * self.CDR_AST_SANDBOX_FACTOR) + 1.6, 4) for v in cdr_sein_ast_sa_samples]
        cdr_sein_ast_sa_n = len(cdr_sein_ast_sa_scaled)
        cdr_sein_ast_sa_mean = sum(cdr_sein_ast_sa_scaled) / float(cdr_sein_ast_sa_n)
        cdr_sein_ast_sa_var = sum((x - cdr_sein_ast_sa_mean) ** 2 for x in cdr_sein_ast_sa_scaled) / float(cdr_sein_ast_sa_n)
        cdr_sein_ast_sa_std = math.sqrt(cdr_sein_ast_sa_var) or 1e-6
        cdr_sein_ast_sa_outliers = sum(1 for x in cdr_sein_ast_sa_scaled if abs(x - cdr_sein_ast_sa_mean) > 2.0 * cdr_sein_ast_sa_std)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "count": cdr_sein_ast_sa_n,
            "mean": round(cdr_sein_ast_sa_mean, 4),
            "std_dev": round(cdr_sein_ast_sa_std, 4),
            "outliers": cdr_sein_ast_sa_outliers,
        }

    def filter_ast_sandbox_above_sein(self, min_cpu_millis: float = 7.0) -> List[CodeRunnerSearchIndexerAstSandboxRecord]:
        """Return AstSandbox records in search_indexer where cpu_millis_sein >= threshold."""
        return [r for r in self._cdr_sein_ast_sa_registry.values() if r.cpu_millis_sein >= min_cpu_millis]

    def export_ast_sandbox_snapshot_sein(self) -> str:
        """Serialize AstSandbox search_indexer registry state as JSON snapshot."""
        cdr_sein_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_sein_stage,
                "cpu_millis": r.cpu_millis_sein,
                "score": r.compute_ast_sandbox_score_sein(),
            }
            for r in self._cdr_sein_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "search_indexer", "entity": "AstSandbox", "rows": cdr_sein_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerSearchIndexerMemoryLimitRecord:
    """Full-Text Search Indexer record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_sein_stage: str = "SANDBOXED"
    peak_kb_sein: float = 21.7
    cdr_sein_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "memory_limit"])
    cdr_sein_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_sein(self, weight: float = 1.18) -> float:
        """Evaluate sein weighted peak_kb score for MemoryLimit."""
        cdr_sein_memory_raw = (self.peak_kb_sein * weight) + 3.7
        cdr_sein_memory_clamped = max(18.0, min(185.0, cdr_sein_memory_raw))
        return round(cdr_sein_memory_clamped, 4)

    def validate_memory_limit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit search_indexer invariants and peak_kb bounds [18.0, 185.0]."""
        cdr_sein_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_sein_memory_issues.append("CDR-sein-02: missing memory_limit_id")
        if self.peak_kb_sein < 18.0 or self.peak_kb_sein > 185.0:
            cdr_sein_memory_issues.append(f"CDR-sein-02: peak_kb={self.peak_kb_sein} outside [18.0, 185.0]")
        if self.code_runner_sein_stage not in CDR_SEARCH_INDEXER_STATES:
            cdr_sein_memory_issues.append(f"CDR-sein-02: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_memory_issues) == 0, cdr_sein_memory_issues


class CodeRunnerSearchIndexerMemoryLimitProcessor:
    """Full-Text Search Indexer processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 185
    CDR_MEMORY_LIMIT_FACTOR = 1.18

    def __init__(self):
        self._cdr_sein_memory_registry: Dict[str, CodeRunnerSearchIndexerMemoryLimitRecord] = {}
        self._cdr_sein_memory_audit: List[str] = []

    def upsert_memory_limit_sein(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerSearchIndexerMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in search_indexer."""
        cdr_sein_memory_rec = CodeRunnerSearchIndexerMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_sein_stage=stage,
            peak_kb_sein=float(value),
        )
        self._cdr_sein_memory_registry[rec_id] = cdr_sein_memory_rec
        self._cdr_sein_memory_audit.append(f"CDR:sein:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_sein_memory_rec

    def smooth_memory_limit_series(self, cdr_sein_memory_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over MemoryLimit peak_kb time series."""
        if not cdr_sein_memory_series:
            return {"entity": "MemoryLimit", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cdr_sein_memory_ema = cdr_sein_memory_series[0] * self.CDR_MEMORY_LIMIT_FACTOR
        cdr_sein_memory_prev = cdr_sein_memory_ema
        for cdr_sein_memory_pt in cdr_sein_memory_series[1:]:
            cdr_sein_memory_prev = cdr_sein_memory_ema
            cdr_sein_memory_adj = (cdr_sein_memory_pt * self.CDR_MEMORY_LIMIT_FACTOR) + 3.7
            cdr_sein_memory_ema = (alpha * cdr_sein_memory_adj) + ((1.0 - alpha) * cdr_sein_memory_ema)
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "ema": round(cdr_sein_memory_ema, 4),
            "slope": round(cdr_sein_memory_ema - cdr_sein_memory_prev, 4),
        }

    def filter_memory_limit_above_sein(self, min_peak_kb: float = 21.5) -> List[CodeRunnerSearchIndexerMemoryLimitRecord]:
        """Return MemoryLimit records in search_indexer where peak_kb_sein >= threshold."""
        return [r for r in self._cdr_sein_memory_registry.values() if r.peak_kb_sein >= min_peak_kb]

    def export_memory_limit_snapshot_sein(self) -> str:
        """Serialize MemoryLimit search_indexer registry state as JSON snapshot."""
        cdr_sein_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_sein_stage,
                "peak_kb": r.peak_kb_sein,
                "score": r.compute_memory_limit_score_sein(),
            }
            for r in self._cdr_sein_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "search_indexer", "entity": "MemoryLimit", "rows": cdr_sein_memory_rows}, indent=2)

@dataclass
class CodeRunnerSearchIndexerTestHarnessRecord:
    """Full-Text Search Indexer record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_sein_stage: str = "EXECUTED"
    pass_ratio_sein: float = 5.1
    cdr_sein_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "test_harness"])
    cdr_sein_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted pass_ratio score for TestHarness."""
        cdr_sein_test_h_raw = (self.pass_ratio_sein * weight) + 1.1
        cdr_sein_test_h_clamped = max(4.0, min(64.0, cdr_sein_test_h_raw))
        return round(cdr_sein_test_h_clamped, 4)

    def validate_test_harness_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness search_indexer invariants and pass_ratio bounds [4.0, 64.0]."""
        cdr_sein_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_sein_test_h_issues.append("CDR-sein-03: missing test_harness_id")
        if self.pass_ratio_sein < 4.0 or self.pass_ratio_sein > 64.0:
            cdr_sein_test_h_issues.append(f"CDR-sein-03: pass_ratio={self.pass_ratio_sein} outside [4.0, 64.0]")
        if self.code_runner_sein_stage not in CDR_SEARCH_INDEXER_STATES:
            cdr_sein_test_h_issues.append(f"CDR-sein-03: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_test_h_issues) == 0, cdr_sein_test_h_issues


class CodeRunnerSearchIndexerTestHarnessProcessor:
    """Full-Text Search Indexer processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 64
    CDR_TEST_HARNESS_FACTOR = 1.35

    def __init__(self):
        self._cdr_sein_test_h_registry: Dict[str, CodeRunnerSearchIndexerTestHarnessRecord] = {}
        self._cdr_sein_test_h_audit: List[str] = []

    def upsert_test_harness_sein(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerSearchIndexerTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in search_indexer."""
        cdr_sein_test_h_rec = CodeRunnerSearchIndexerTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_sein_stage=stage,
            pass_ratio_sein=float(value),
        )
        self._cdr_sein_test_h_registry[rec_id] = cdr_sein_test_h_rec
        self._cdr_sein_test_h_audit.append(f"CDR:sein:TestHarness:{rec_id}={value:.2f}")
        return cdr_sein_test_h_rec

    def quantiles_test_harness_band(self, cdr_sein_test_h_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TestHarness pass_ratio."""
        if not cdr_sein_test_h_values:
            return {"entity": "TestHarness", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_sein_test_h_sorted = sorted(round(v * self.CDR_TEST_HARNESS_FACTOR + 1.1, 4) for v in cdr_sein_test_h_values)
        cdr_sein_test_h_k = len(cdr_sein_test_h_sorted) - 1
        cdr_sein_test_h_p25 = cdr_sein_test_h_sorted[int(0.25 * cdr_sein_test_h_k)]
        cdr_sein_test_h_p50 = cdr_sein_test_h_sorted[int(0.50 * cdr_sein_test_h_k)]
        cdr_sein_test_h_p90 = cdr_sein_test_h_sorted[int(0.90 * cdr_sein_test_h_k)]
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "p25": cdr_sein_test_h_p25,
            "p50": cdr_sein_test_h_p50,
            "p90": cdr_sein_test_h_p90,
        }

    def filter_test_harness_above_sein(self, min_pass_ratio: float = 11.0) -> List[CodeRunnerSearchIndexerTestHarnessRecord]:
        """Return TestHarness records in search_indexer where pass_ratio_sein >= threshold."""
        return [r for r in self._cdr_sein_test_h_registry.values() if r.pass_ratio_sein >= min_pass_ratio]

    def export_test_harness_snapshot_sein(self) -> str:
        """Serialize TestHarness search_indexer registry state as JSON snapshot."""
        cdr_sein_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_sein_stage,
                "pass_ratio": r.pass_ratio_sein,
                "score": r.compute_test_harness_score_sein(),
            }
            for r in self._cdr_sein_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "search_indexer", "entity": "TestHarness", "rows": cdr_sein_test_h_rows}, indent=2)

@dataclass
class CodeRunnerSearchIndexerStdoutCaptureRecord:
    """Full-Text Search Indexer record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_sein_stage: str = "GRADED"
    ast_nodes_sein: float = 18.2
    cdr_sein_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "stdout_capture"])
    cdr_sein_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted ast_nodes score for StdoutCapture."""
        cdr_sein_stdout_raw = (self.ast_nodes_sein * weight) + 3.2
        cdr_sein_stdout_clamped = max(15.0, min(93.0, cdr_sein_stdout_raw))
        return round(cdr_sein_stdout_clamped, 4)

    def validate_stdout_capture_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture search_indexer invariants and ast_nodes bounds [15.0, 93.0]."""
        cdr_sein_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_sein_stdout_issues.append("CDR-sein-04: missing stdout_capture_id")
        if self.ast_nodes_sein < 15.0 or self.ast_nodes_sein > 93.0:
            cdr_sein_stdout_issues.append(f"CDR-sein-04: ast_nodes={self.ast_nodes_sein} outside [15.0, 93.0]")
        if self.code_runner_sein_stage not in CDR_SEARCH_INDEXER_STATES:
            cdr_sein_stdout_issues.append(f"CDR-sein-04: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_stdout_issues) == 0, cdr_sein_stdout_issues


class CodeRunnerSearchIndexerStdoutCaptureProcessor:
    """Full-Text Search Indexer processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 93
    CDR_STDOUT_CAPTURE_FACTOR = 1.52

    def __init__(self):
        self._cdr_sein_stdout_registry: Dict[str, CodeRunnerSearchIndexerStdoutCaptureRecord] = {}
        self._cdr_sein_stdout_audit: List[str] = []

    def upsert_stdout_capture_sein(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerSearchIndexerStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in search_indexer."""
        cdr_sein_stdout_rec = CodeRunnerSearchIndexerStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_sein_stage=stage,
            ast_nodes_sein=float(value),
        )
        self._cdr_sein_stdout_registry[rec_id] = cdr_sein_stdout_rec
        self._cdr_sein_stdout_audit.append(f"CDR:sein:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_sein_stdout_rec

    def audit_stdout_capture_drift(self, cdr_sein_stdout_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StdoutCapture threshold drift and integrity digest."""
        cdr_sein_stdout_breaches = [x for x in cdr_sein_stdout_obs if x < 15.0 or x > 93.0]
        cdr_sein_stdout_digest_src = f"CDR:sein:StdoutCapture:{len(cdr_sein_stdout_obs)}:{len(cdr_sein_stdout_breaches)}"
        cdr_sein_stdout_digest = hashlib.sha256(cdr_sein_stdout_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_sein_stdout_ratio = round(len(cdr_sein_stdout_breaches) / float(len(cdr_sein_stdout_obs)), 4) if cdr_sein_stdout_obs else 0.0
        return {
            "entity": "StdoutCapture",
            "total": len(cdr_sein_stdout_obs),
            "breaches": len(cdr_sein_stdout_breaches),
            "breach_ratio": cdr_sein_stdout_ratio,
            "digest": cdr_sein_stdout_digest,
        }

    def filter_stdout_capture_above_sein(self, min_ast_nodes: float = 25.5) -> List[CodeRunnerSearchIndexerStdoutCaptureRecord]:
        """Return StdoutCapture records in search_indexer where ast_nodes_sein >= threshold."""
        return [r for r in self._cdr_sein_stdout_registry.values() if r.ast_nodes_sein >= min_ast_nodes]

    def export_stdout_capture_snapshot_sein(self) -> str:
        """Serialize StdoutCapture search_indexer registry state as JSON snapshot."""
        cdr_sein_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_sein_stage,
                "ast_nodes": r.ast_nodes_sein,
                "score": r.compute_stdout_capture_score_sein(),
            }
            for r in self._cdr_sein_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "search_indexer", "entity": "StdoutCapture", "rows": cdr_sein_stdout_rows}, indent=2)

@dataclass
class CodeRunnerSearchIndexerRuntimeQuotaRecord:
    """Full-Text Search Indexer record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_sein_stage: str = "PARSED"
    cpu_millis_sein: float = 1.6
    cdr_sein_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "runtime_quota"])
    cdr_sein_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted cpu_millis score for RuntimeQuota."""
        cdr_sein_runtim_raw = (self.cpu_millis_sein * weight) + 0.6
        cdr_sein_runtim_clamped = max(1.0, min(122.0, cdr_sein_runtim_raw))
        return round(cdr_sein_runtim_clamped, 4)

    def validate_runtime_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota search_indexer invariants and cpu_millis bounds [1.0, 122.0]."""
        cdr_sein_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_sein_runtim_issues.append("CDR-sein-05: missing runtime_quota_id")
        if self.cpu_millis_sein < 1.0 or self.cpu_millis_sein > 122.0:
            cdr_sein_runtim_issues.append(f"CDR-sein-05: cpu_millis={self.cpu_millis_sein} outside [1.0, 122.0]")
        if self.code_runner_sein_stage not in CDR_SEARCH_INDEXER_STATES:
            cdr_sein_runtim_issues.append(f"CDR-sein-05: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_runtim_issues) == 0, cdr_sein_runtim_issues


class CodeRunnerSearchIndexerRuntimeQuotaProcessor:
    """Full-Text Search Indexer processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 122
    CDR_RUNTIME_QUOTA_FACTOR = 1.69

    def __init__(self):
        self._cdr_sein_runtim_registry: Dict[str, CodeRunnerSearchIndexerRuntimeQuotaRecord] = {}
        self._cdr_sein_runtim_audit: List[str] = []

    def upsert_runtime_quota_sein(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerSearchIndexerRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in search_indexer."""
        cdr_sein_runtim_rec = CodeRunnerSearchIndexerRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_sein_stage=stage,
            cpu_millis_sein=float(value),
        )
        self._cdr_sein_runtim_registry[rec_id] = cdr_sein_runtim_rec
        self._cdr_sein_runtim_audit.append(f"CDR:sein:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_sein_runtim_rec

    def entropy_runtime_quota_buckets(self, cdr_sein_runtim_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RuntimeQuota."""
        if not cdr_sein_runtim_points:
            return {"entity": "RuntimeQuota", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cdr_sein_runtim_lo, cdr_sein_runtim_hi = min(cdr_sein_runtim_points), max(cdr_sein_runtim_points)
        cdr_sein_runtim_span = (cdr_sein_runtim_hi - cdr_sein_runtim_lo) or 1.0
        cdr_sein_runtim_hist = [0] * bins
        for cdr_sein_runtim_p in cdr_sein_runtim_points:
            cdr_sein_runtim_bi = min(bins - 1, int(((cdr_sein_runtim_p - cdr_sein_runtim_lo) / cdr_sein_runtim_span) * bins))
            cdr_sein_runtim_hist[cdr_sein_runtim_bi] += 1
        cdr_sein_runtim_tot = float(len(cdr_sein_runtim_points))
        cdr_sein_runtim_ent = -sum((c / cdr_sein_runtim_tot) * math.log2(c / cdr_sein_runtim_tot) for c in cdr_sein_runtim_hist if c > 0)
        return {
            "entity": "RuntimeQuota",
            "bins": cdr_sein_runtim_hist,
            "entropy": round(cdr_sein_runtim_ent, 4),
        }

    def filter_runtime_quota_above_sein(self, min_cpu_millis: float = 15.0) -> List[CodeRunnerSearchIndexerRuntimeQuotaRecord]:
        """Return RuntimeQuota records in search_indexer where cpu_millis_sein >= threshold."""
        return [r for r in self._cdr_sein_runtim_registry.values() if r.cpu_millis_sein >= min_cpu_millis]

    def export_runtime_quota_snapshot_sein(self) -> str:
        """Serialize RuntimeQuota search_indexer registry state as JSON snapshot."""
        cdr_sein_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_sein_stage,
                "cpu_millis": r.cpu_millis_sein,
                "score": r.compute_runtime_quota_score_sein(),
            }
            for r in self._cdr_sein_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "search_indexer", "entity": "RuntimeQuota", "rows": cdr_sein_runtim_rows}, indent=2)

@dataclass
class CodeRunnerSearchIndexerExitTraceRecord:
    """Full-Text Search Indexer record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_sein_stage: str = "SANDBOXED"
    peak_kb_sein: float = 14.7
    cdr_sein_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "sein", "exit_trace"])
    cdr_sein_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted peak_kb score for ExitTrace."""
        cdr_sein_exit_t_raw = (self.peak_kb_sein * weight) + 2.7
        cdr_sein_exit_t_clamped = max(12.0, min(151.0, cdr_sein_exit_t_raw))
        return round(cdr_sein_exit_t_clamped, 4)

    def validate_exit_trace_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace search_indexer invariants and peak_kb bounds [12.0, 151.0]."""
        cdr_sein_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_sein_exit_t_issues.append("CDR-sein-06: missing exit_trace_id")
        if self.peak_kb_sein < 12.0 or self.peak_kb_sein > 151.0:
            cdr_sein_exit_t_issues.append(f"CDR-sein-06: peak_kb={self.peak_kb_sein} outside [12.0, 151.0]")
        if self.code_runner_sein_stage not in CDR_SEARCH_INDEXER_STATES:
            cdr_sein_exit_t_issues.append(f"CDR-sein-06: invalid stage {self.code_runner_sein_stage}")
        return len(cdr_sein_exit_t_issues) == 0, cdr_sein_exit_t_issues


class CodeRunnerSearchIndexerExitTraceProcessor:
    """Full-Text Search Indexer processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 151
    CDR_EXIT_TRACE_FACTOR = 1.01

    def __init__(self):
        self._cdr_sein_exit_t_registry: Dict[str, CodeRunnerSearchIndexerExitTraceRecord] = {}
        self._cdr_sein_exit_t_audit: List[str] = []

    def upsert_exit_trace_sein(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerSearchIndexerExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in search_indexer."""
        cdr_sein_exit_t_rec = CodeRunnerSearchIndexerExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_sein_stage=stage,
            peak_kb_sein=float(value),
        )
        self._cdr_sein_exit_t_registry[rec_id] = cdr_sein_exit_t_rec
        self._cdr_sein_exit_t_audit.append(f"CDR:sein:ExitTrace:{rec_id}={value:.2f}")
        return cdr_sein_exit_t_rec

    def evaluate_exit_trace_cohort(self, cdr_sein_exit_t_samples: List[float]) -> Dict[str, Any]:
        """Compute ExitTrace cohort dispersion and z-score outlier count."""
        if not cdr_sein_exit_t_samples:
            return {"entity": "ExitTrace", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_sein_exit_t_scaled = [round((v * self.CDR_EXIT_TRACE_FACTOR) + 2.7, 4) for v in cdr_sein_exit_t_samples]
        cdr_sein_exit_t_n = len(cdr_sein_exit_t_scaled)
        cdr_sein_exit_t_mean = sum(cdr_sein_exit_t_scaled) / float(cdr_sein_exit_t_n)
        cdr_sein_exit_t_var = sum((x - cdr_sein_exit_t_mean) ** 2 for x in cdr_sein_exit_t_scaled) / float(cdr_sein_exit_t_n)
        cdr_sein_exit_t_std = math.sqrt(cdr_sein_exit_t_var) or 1e-6
        cdr_sein_exit_t_outliers = sum(1 for x in cdr_sein_exit_t_scaled if abs(x - cdr_sein_exit_t_mean) > 2.0 * cdr_sein_exit_t_std)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "count": cdr_sein_exit_t_n,
            "mean": round(cdr_sein_exit_t_mean, 4),
            "std_dev": round(cdr_sein_exit_t_std, 4),
            "outliers": cdr_sein_exit_t_outliers,
        }

    def filter_exit_trace_above_sein(self, min_peak_kb: float = 29.5) -> List[CodeRunnerSearchIndexerExitTraceRecord]:
        """Return ExitTrace records in search_indexer where peak_kb_sein >= threshold."""
        return [r for r in self._cdr_sein_exit_t_registry.values() if r.peak_kb_sein >= min_peak_kb]

    def export_exit_trace_snapshot_sein(self) -> str:
        """Serialize ExitTrace search_indexer registry state as JSON snapshot."""
        cdr_sein_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_sein_stage,
                "peak_kb": r.peak_kb_sein,
                "score": r.compute_exit_trace_score_sein(),
            }
            for r in self._cdr_sein_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "search_indexer", "entity": "ExitTrace", "rows": cdr_sein_exit_t_rows}, indent=2)
