"""Enterprise LMS Code Runner: Alert & Notification Dispatcher.

Domain Code: CDR | Module: code_runner.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
CDR_NOTIFICATION_DISPATCHER_SEED = 270
CDR_NOTIFICATION_DISPATCHER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_NOTIFICATION_DISPATCHER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerNotificationDispatcherDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.45
    peak_kb: float = 1.0
    pass_ratio: float = 10.0
    ast_nodes: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_notification_dispatcher_270"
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

class CodeRunnerNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 370):
        self.capacity = capacity
        self._code_runner_notification_dispatcher_items: Dict[str, CodeRunnerNotificationDispatcherDescriptor] = {}
        self._code_runner_notification_dispatcher_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerNotificationDispatcherDescriptor) -> CodeRunnerNotificationDispatcherDescriptor:
        """Register AstSandbox descriptor inside Code Runner notification_dispatcher."""
        uid = item.code_runner_uid
        self._code_runner_notification_dispatcher_items[uid] = item
        self._code_runner_notification_dispatcher_events.append(f"CDR:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_notification_dispatcher_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "notification_dispatcher", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerNotificationDispatcherAstSandboxRecord:
    """Alert & Notification Dispatcher record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_nodi_stage: str = "PARSED"
    cpu_millis_nodi: float = 22.1
    cdr_nodi_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "nodi", "ast_sandbox"])
    cdr_nodi_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_nodi(self, weight: float = 1.15) -> float:
        """Evaluate nodi weighted cpu_millis score for AstSandbox."""
        cdr_nodi_ast_sa_raw = (self.cpu_millis_nodi * weight) + 1.1
        cdr_nodi_ast_sa_clamped = max(21.0, min(170.0, cdr_nodi_ast_sa_raw))
        return round(cdr_nodi_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox notification_dispatcher invariants and cpu_millis bounds [21.0, 170.0]."""
        cdr_nodi_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_nodi_ast_sa_issues.append("CDR-nodi-01: missing ast_sandbox_id")
        if self.cpu_millis_nodi < 21.0 or self.cpu_millis_nodi > 170.0:
            cdr_nodi_ast_sa_issues.append(f"CDR-nodi-01: cpu_millis={self.cpu_millis_nodi} outside [21.0, 170.0]")
        if self.code_runner_nodi_stage not in CDR_NOTIFICATION_DISPATCHER_STATES:
            cdr_nodi_ast_sa_issues.append(f"CDR-nodi-01: invalid stage {self.code_runner_nodi_stage}")
        return len(cdr_nodi_ast_sa_issues) == 0, cdr_nodi_ast_sa_issues


class CodeRunnerNotificationDispatcherAstSandboxProcessor:
    """Alert & Notification Dispatcher processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 170
    CDR_AST_SANDBOX_FACTOR = 1.15

    def __init__(self):
        self._cdr_nodi_ast_sa_registry: Dict[str, CodeRunnerNotificationDispatcherAstSandboxRecord] = {}
        self._cdr_nodi_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_nodi(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerNotificationDispatcherAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in notification_dispatcher."""
        cdr_nodi_ast_sa_rec = CodeRunnerNotificationDispatcherAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_nodi_stage=stage,
            cpu_millis_nodi=float(value),
        )
        self._cdr_nodi_ast_sa_registry[rec_id] = cdr_nodi_ast_sa_rec
        self._cdr_nodi_ast_sa_audit.append(f"CDR:nodi:AstSandbox:{rec_id}={value:.2f}")
        return cdr_nodi_ast_sa_rec

    def quantiles_ast_sandbox_band(self, cdr_nodi_ast_sa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstSandbox cpu_millis."""
        if not cdr_nodi_ast_sa_values:
            return {"entity": "AstSandbox", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_nodi_ast_sa_sorted = sorted(round(v * self.CDR_AST_SANDBOX_FACTOR + 1.1, 4) for v in cdr_nodi_ast_sa_values)
        cdr_nodi_ast_sa_k = len(cdr_nodi_ast_sa_sorted) - 1
        cdr_nodi_ast_sa_p25 = cdr_nodi_ast_sa_sorted[int(0.25 * cdr_nodi_ast_sa_k)]
        cdr_nodi_ast_sa_p50 = cdr_nodi_ast_sa_sorted[int(0.50 * cdr_nodi_ast_sa_k)]
        cdr_nodi_ast_sa_p90 = cdr_nodi_ast_sa_sorted[int(0.90 * cdr_nodi_ast_sa_k)]
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "p25": cdr_nodi_ast_sa_p25,
            "p50": cdr_nodi_ast_sa_p50,
            "p90": cdr_nodi_ast_sa_p90,
        }

    def filter_ast_sandbox_above_nodi(self, min_cpu_millis: float = 21.0) -> List[CodeRunnerNotificationDispatcherAstSandboxRecord]:
        """Return AstSandbox records in notification_dispatcher where cpu_millis_nodi >= threshold."""
        return [r for r in self._cdr_nodi_ast_sa_registry.values() if r.cpu_millis_nodi >= min_cpu_millis]

    def export_ast_sandbox_snapshot_nodi(self) -> str:
        """Serialize AstSandbox notification_dispatcher registry state as JSON snapshot."""
        cdr_nodi_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_nodi_stage,
                "cpu_millis": r.cpu_millis_nodi,
                "score": r.compute_ast_sandbox_score_nodi(),
            }
            for r in self._cdr_nodi_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "notification_dispatcher", "entity": "AstSandbox", "rows": cdr_nodi_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerNotificationDispatcherMemoryLimitRecord:
    """Alert & Notification Dispatcher record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_nodi_stage: str = "SANDBOXED"
    peak_kb_nodi: float = 11.6
    cdr_nodi_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "nodi", "memory_limit"])
    cdr_nodi_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_nodi(self, weight: float = 1.32) -> float:
        """Evaluate nodi weighted peak_kb score for MemoryLimit."""
        cdr_nodi_memory_raw = (self.peak_kb_nodi * weight) + 4.6
        cdr_nodi_memory_clamped = max(7.0, min(199.0, cdr_nodi_memory_raw))
        return round(cdr_nodi_memory_clamped, 4)

    def validate_memory_limit_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit notification_dispatcher invariants and peak_kb bounds [7.0, 199.0]."""
        cdr_nodi_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_nodi_memory_issues.append("CDR-nodi-02: missing memory_limit_id")
        if self.peak_kb_nodi < 7.0 or self.peak_kb_nodi > 199.0:
            cdr_nodi_memory_issues.append(f"CDR-nodi-02: peak_kb={self.peak_kb_nodi} outside [7.0, 199.0]")
        if self.code_runner_nodi_stage not in CDR_NOTIFICATION_DISPATCHER_STATES:
            cdr_nodi_memory_issues.append(f"CDR-nodi-02: invalid stage {self.code_runner_nodi_stage}")
        return len(cdr_nodi_memory_issues) == 0, cdr_nodi_memory_issues


class CodeRunnerNotificationDispatcherMemoryLimitProcessor:
    """Alert & Notification Dispatcher processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 199
    CDR_MEMORY_LIMIT_FACTOR = 1.32

    def __init__(self):
        self._cdr_nodi_memory_registry: Dict[str, CodeRunnerNotificationDispatcherMemoryLimitRecord] = {}
        self._cdr_nodi_memory_audit: List[str] = []

    def upsert_memory_limit_nodi(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerNotificationDispatcherMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in notification_dispatcher."""
        cdr_nodi_memory_rec = CodeRunnerNotificationDispatcherMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_nodi_stage=stage,
            peak_kb_nodi=float(value),
        )
        self._cdr_nodi_memory_registry[rec_id] = cdr_nodi_memory_rec
        self._cdr_nodi_memory_audit.append(f"CDR:nodi:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_nodi_memory_rec

    def audit_memory_limit_drift(self, cdr_nodi_memory_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MemoryLimit threshold drift and integrity digest."""
        cdr_nodi_memory_breaches = [x for x in cdr_nodi_memory_obs if x < 7.0 or x > 199.0]
        cdr_nodi_memory_digest_src = f"CDR:nodi:MemoryLimit:{len(cdr_nodi_memory_obs)}:{len(cdr_nodi_memory_breaches)}"
        cdr_nodi_memory_digest = hashlib.sha256(cdr_nodi_memory_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_nodi_memory_ratio = round(len(cdr_nodi_memory_breaches) / float(len(cdr_nodi_memory_obs)), 4) if cdr_nodi_memory_obs else 0.0
        return {
            "entity": "MemoryLimit",
            "total": len(cdr_nodi_memory_obs),
            "breaches": len(cdr_nodi_memory_breaches),
            "breach_ratio": cdr_nodi_memory_ratio,
            "digest": cdr_nodi_memory_digest,
        }

    def filter_memory_limit_above_nodi(self, min_peak_kb: float = 10.5) -> List[CodeRunnerNotificationDispatcherMemoryLimitRecord]:
        """Return MemoryLimit records in notification_dispatcher where peak_kb_nodi >= threshold."""
        return [r for r in self._cdr_nodi_memory_registry.values() if r.peak_kb_nodi >= min_peak_kb]

    def export_memory_limit_snapshot_nodi(self) -> str:
        """Serialize MemoryLimit notification_dispatcher registry state as JSON snapshot."""
        cdr_nodi_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_nodi_stage,
                "peak_kb": r.peak_kb_nodi,
                "score": r.compute_memory_limit_score_nodi(),
            }
            for r in self._cdr_nodi_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "notification_dispatcher", "entity": "MemoryLimit", "rows": cdr_nodi_memory_rows}, indent=2)

@dataclass
class CodeRunnerNotificationDispatcherTestHarnessRecord:
    """Alert & Notification Dispatcher record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_nodi_stage: str = "EXECUTED"
    pass_ratio_nodi: float = 21.4
    cdr_nodi_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "nodi", "test_harness"])
    cdr_nodi_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_nodi(self, weight: float = 1.49) -> float:
        """Evaluate nodi weighted pass_ratio score for TestHarness."""
        cdr_nodi_test_h_raw = (self.pass_ratio_nodi * weight) + 3.4
        cdr_nodi_test_h_clamped = max(18.0, min(78.0, cdr_nodi_test_h_raw))
        return round(cdr_nodi_test_h_clamped, 4)

    def validate_test_harness_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness notification_dispatcher invariants and pass_ratio bounds [18.0, 78.0]."""
        cdr_nodi_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_nodi_test_h_issues.append("CDR-nodi-03: missing test_harness_id")
        if self.pass_ratio_nodi < 18.0 or self.pass_ratio_nodi > 78.0:
            cdr_nodi_test_h_issues.append(f"CDR-nodi-03: pass_ratio={self.pass_ratio_nodi} outside [18.0, 78.0]")
        if self.code_runner_nodi_stage not in CDR_NOTIFICATION_DISPATCHER_STATES:
            cdr_nodi_test_h_issues.append(f"CDR-nodi-03: invalid stage {self.code_runner_nodi_stage}")
        return len(cdr_nodi_test_h_issues) == 0, cdr_nodi_test_h_issues


class CodeRunnerNotificationDispatcherTestHarnessProcessor:
    """Alert & Notification Dispatcher processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 78
    CDR_TEST_HARNESS_FACTOR = 1.49

    def __init__(self):
        self._cdr_nodi_test_h_registry: Dict[str, CodeRunnerNotificationDispatcherTestHarnessRecord] = {}
        self._cdr_nodi_test_h_audit: List[str] = []

    def upsert_test_harness_nodi(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerNotificationDispatcherTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in notification_dispatcher."""
        cdr_nodi_test_h_rec = CodeRunnerNotificationDispatcherTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_nodi_stage=stage,
            pass_ratio_nodi=float(value),
        )
        self._cdr_nodi_test_h_registry[rec_id] = cdr_nodi_test_h_rec
        self._cdr_nodi_test_h_audit.append(f"CDR:nodi:TestHarness:{rec_id}={value:.2f}")
        return cdr_nodi_test_h_rec

    def entropy_test_harness_buckets(self, cdr_nodi_test_h_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for TestHarness."""
        if not cdr_nodi_test_h_points:
            return {"entity": "TestHarness", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        cdr_nodi_test_h_lo, cdr_nodi_test_h_hi = min(cdr_nodi_test_h_points), max(cdr_nodi_test_h_points)
        cdr_nodi_test_h_span = (cdr_nodi_test_h_hi - cdr_nodi_test_h_lo) or 1.0
        cdr_nodi_test_h_hist = [0] * bins
        for cdr_nodi_test_h_p in cdr_nodi_test_h_points:
            cdr_nodi_test_h_bi = min(bins - 1, int(((cdr_nodi_test_h_p - cdr_nodi_test_h_lo) / cdr_nodi_test_h_span) * bins))
            cdr_nodi_test_h_hist[cdr_nodi_test_h_bi] += 1
        cdr_nodi_test_h_tot = float(len(cdr_nodi_test_h_points))
        cdr_nodi_test_h_ent = -sum((c / cdr_nodi_test_h_tot) * math.log2(c / cdr_nodi_test_h_tot) for c in cdr_nodi_test_h_hist if c > 0)
        return {
            "entity": "TestHarness",
            "bins": cdr_nodi_test_h_hist,
            "entropy": round(cdr_nodi_test_h_ent, 4),
        }

    def filter_test_harness_above_nodi(self, min_pass_ratio: float = 25.0) -> List[CodeRunnerNotificationDispatcherTestHarnessRecord]:
        """Return TestHarness records in notification_dispatcher where pass_ratio_nodi >= threshold."""
        return [r for r in self._cdr_nodi_test_h_registry.values() if r.pass_ratio_nodi >= min_pass_ratio]

    def export_test_harness_snapshot_nodi(self) -> str:
        """Serialize TestHarness notification_dispatcher registry state as JSON snapshot."""
        cdr_nodi_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_nodi_stage,
                "pass_ratio": r.pass_ratio_nodi,
                "score": r.compute_test_harness_score_nodi(),
            }
            for r in self._cdr_nodi_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "notification_dispatcher", "entity": "TestHarness", "rows": cdr_nodi_test_h_rows}, indent=2)

@dataclass
class CodeRunnerNotificationDispatcherStdoutCaptureRecord:
    """Alert & Notification Dispatcher record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_nodi_stage: str = "GRADED"
    ast_nodes_nodi: float = 6.2
    cdr_nodi_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "nodi", "stdout_capture"])
    cdr_nodi_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_nodi(self, weight: float = 1.66) -> float:
        """Evaluate nodi weighted ast_nodes score for StdoutCapture."""
        cdr_nodi_stdout_raw = (self.ast_nodes_nodi * weight) + 2.2
        cdr_nodi_stdout_clamped = max(4.0, min(107.0, cdr_nodi_stdout_raw))
        return round(cdr_nodi_stdout_clamped, 4)

    def validate_stdout_capture_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture notification_dispatcher invariants and ast_nodes bounds [4.0, 107.0]."""
        cdr_nodi_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_nodi_stdout_issues.append("CDR-nodi-04: missing stdout_capture_id")
        if self.ast_nodes_nodi < 4.0 or self.ast_nodes_nodi > 107.0:
            cdr_nodi_stdout_issues.append(f"CDR-nodi-04: ast_nodes={self.ast_nodes_nodi} outside [4.0, 107.0]")
        if self.code_runner_nodi_stage not in CDR_NOTIFICATION_DISPATCHER_STATES:
            cdr_nodi_stdout_issues.append(f"CDR-nodi-04: invalid stage {self.code_runner_nodi_stage}")
        return len(cdr_nodi_stdout_issues) == 0, cdr_nodi_stdout_issues


class CodeRunnerNotificationDispatcherStdoutCaptureProcessor:
    """Alert & Notification Dispatcher processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 107
    CDR_STDOUT_CAPTURE_FACTOR = 1.66

    def __init__(self):
        self._cdr_nodi_stdout_registry: Dict[str, CodeRunnerNotificationDispatcherStdoutCaptureRecord] = {}
        self._cdr_nodi_stdout_audit: List[str] = []

    def upsert_stdout_capture_nodi(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerNotificationDispatcherStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in notification_dispatcher."""
        cdr_nodi_stdout_rec = CodeRunnerNotificationDispatcherStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_nodi_stage=stage,
            ast_nodes_nodi=float(value),
        )
        self._cdr_nodi_stdout_registry[rec_id] = cdr_nodi_stdout_rec
        self._cdr_nodi_stdout_audit.append(f"CDR:nodi:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_nodi_stdout_rec

    def evaluate_stdout_capture_cohort(self, cdr_nodi_stdout_samples: List[float]) -> Dict[str, Any]:
        """Compute StdoutCapture cohort dispersion and z-score outlier count."""
        if not cdr_nodi_stdout_samples:
            return {"entity": "StdoutCapture", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_nodi_stdout_scaled = [round((v * self.CDR_STDOUT_CAPTURE_FACTOR) + 2.2, 4) for v in cdr_nodi_stdout_samples]
        cdr_nodi_stdout_n = len(cdr_nodi_stdout_scaled)
        cdr_nodi_stdout_mean = sum(cdr_nodi_stdout_scaled) / float(cdr_nodi_stdout_n)
        cdr_nodi_stdout_var = sum((x - cdr_nodi_stdout_mean) ** 2 for x in cdr_nodi_stdout_scaled) / float(cdr_nodi_stdout_n)
        cdr_nodi_stdout_std = math.sqrt(cdr_nodi_stdout_var) or 1e-6
        cdr_nodi_stdout_outliers = sum(1 for x in cdr_nodi_stdout_scaled if abs(x - cdr_nodi_stdout_mean) > 2.0 * cdr_nodi_stdout_std)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "count": cdr_nodi_stdout_n,
            "mean": round(cdr_nodi_stdout_mean, 4),
            "std_dev": round(cdr_nodi_stdout_std, 4),
            "outliers": cdr_nodi_stdout_outliers,
        }

    def filter_stdout_capture_above_nodi(self, min_ast_nodes: float = 14.5) -> List[CodeRunnerNotificationDispatcherStdoutCaptureRecord]:
        """Return StdoutCapture records in notification_dispatcher where ast_nodes_nodi >= threshold."""
        return [r for r in self._cdr_nodi_stdout_registry.values() if r.ast_nodes_nodi >= min_ast_nodes]

    def export_stdout_capture_snapshot_nodi(self) -> str:
        """Serialize StdoutCapture notification_dispatcher registry state as JSON snapshot."""
        cdr_nodi_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_nodi_stage,
                "ast_nodes": r.ast_nodes_nodi,
                "score": r.compute_stdout_capture_score_nodi(),
            }
            for r in self._cdr_nodi_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "notification_dispatcher", "entity": "StdoutCapture", "rows": cdr_nodi_stdout_rows}, indent=2)

@dataclass
class CodeRunnerNotificationDispatcherRuntimeQuotaRecord:
    """Alert & Notification Dispatcher record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_nodi_stage: str = "PARSED"
    cpu_millis_nodi: float = 16.0
    cdr_nodi_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "nodi", "runtime_quota"])
    cdr_nodi_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_nodi(self, weight: float = 1.83) -> float:
        """Evaluate nodi weighted cpu_millis score for RuntimeQuota."""
        cdr_nodi_runtim_raw = (self.cpu_millis_nodi * weight) + 1.0
        cdr_nodi_runtim_clamped = max(15.0, min(136.0, cdr_nodi_runtim_raw))
        return round(cdr_nodi_runtim_clamped, 4)

    def validate_runtime_quota_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota notification_dispatcher invariants and cpu_millis bounds [15.0, 136.0]."""
        cdr_nodi_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_nodi_runtim_issues.append("CDR-nodi-05: missing runtime_quota_id")
        if self.cpu_millis_nodi < 15.0 or self.cpu_millis_nodi > 136.0:
            cdr_nodi_runtim_issues.append(f"CDR-nodi-05: cpu_millis={self.cpu_millis_nodi} outside [15.0, 136.0]")
        if self.code_runner_nodi_stage not in CDR_NOTIFICATION_DISPATCHER_STATES:
            cdr_nodi_runtim_issues.append(f"CDR-nodi-05: invalid stage {self.code_runner_nodi_stage}")
        return len(cdr_nodi_runtim_issues) == 0, cdr_nodi_runtim_issues


class CodeRunnerNotificationDispatcherRuntimeQuotaProcessor:
    """Alert & Notification Dispatcher processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 136
    CDR_RUNTIME_QUOTA_FACTOR = 1.83

    def __init__(self):
        self._cdr_nodi_runtim_registry: Dict[str, CodeRunnerNotificationDispatcherRuntimeQuotaRecord] = {}
        self._cdr_nodi_runtim_audit: List[str] = []

    def upsert_runtime_quota_nodi(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerNotificationDispatcherRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in notification_dispatcher."""
        cdr_nodi_runtim_rec = CodeRunnerNotificationDispatcherRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_nodi_stage=stage,
            cpu_millis_nodi=float(value),
        )
        self._cdr_nodi_runtim_registry[rec_id] = cdr_nodi_runtim_rec
        self._cdr_nodi_runtim_audit.append(f"CDR:nodi:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_nodi_runtim_rec

    def smooth_runtime_quota_series(self, cdr_nodi_runtim_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over RuntimeQuota cpu_millis time series."""
        if not cdr_nodi_runtim_series:
            return {"entity": "RuntimeQuota", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        cdr_nodi_runtim_ema = cdr_nodi_runtim_series[0] * self.CDR_RUNTIME_QUOTA_FACTOR
        cdr_nodi_runtim_prev = cdr_nodi_runtim_ema
        for cdr_nodi_runtim_pt in cdr_nodi_runtim_series[1:]:
            cdr_nodi_runtim_prev = cdr_nodi_runtim_ema
            cdr_nodi_runtim_adj = (cdr_nodi_runtim_pt * self.CDR_RUNTIME_QUOTA_FACTOR) + 1.0
            cdr_nodi_runtim_ema = (alpha * cdr_nodi_runtim_adj) + ((1.0 - alpha) * cdr_nodi_runtim_ema)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "ema": round(cdr_nodi_runtim_ema, 4),
            "slope": round(cdr_nodi_runtim_ema - cdr_nodi_runtim_prev, 4),
        }

    def filter_runtime_quota_above_nodi(self, min_cpu_millis: float = 29.0) -> List[CodeRunnerNotificationDispatcherRuntimeQuotaRecord]:
        """Return RuntimeQuota records in notification_dispatcher where cpu_millis_nodi >= threshold."""
        return [r for r in self._cdr_nodi_runtim_registry.values() if r.cpu_millis_nodi >= min_cpu_millis]

    def export_runtime_quota_snapshot_nodi(self) -> str:
        """Serialize RuntimeQuota notification_dispatcher registry state as JSON snapshot."""
        cdr_nodi_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_nodi_stage,
                "cpu_millis": r.cpu_millis_nodi,
                "score": r.compute_runtime_quota_score_nodi(),
            }
            for r in self._cdr_nodi_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "notification_dispatcher", "entity": "RuntimeQuota", "rows": cdr_nodi_runtim_rows}, indent=2)

@dataclass
class CodeRunnerNotificationDispatcherExitTraceRecord:
    """Alert & Notification Dispatcher record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_nodi_stage: str = "SANDBOXED"
    peak_kb_nodi: float = 5.5
    cdr_nodi_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "nodi", "exit_trace"])
    cdr_nodi_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_nodi(self, weight: float = 1.15) -> float:
        """Evaluate nodi weighted peak_kb score for ExitTrace."""
        cdr_nodi_exit_t_raw = (self.peak_kb_nodi * weight) + 4.5
        cdr_nodi_exit_t_clamped = max(1.0, min(165.0, cdr_nodi_exit_t_raw))
        return round(cdr_nodi_exit_t_clamped, 4)

    def validate_exit_trace_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace notification_dispatcher invariants and peak_kb bounds [1.0, 165.0]."""
        cdr_nodi_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_nodi_exit_t_issues.append("CDR-nodi-06: missing exit_trace_id")
        if self.peak_kb_nodi < 1.0 or self.peak_kb_nodi > 165.0:
            cdr_nodi_exit_t_issues.append(f"CDR-nodi-06: peak_kb={self.peak_kb_nodi} outside [1.0, 165.0]")
        if self.code_runner_nodi_stage not in CDR_NOTIFICATION_DISPATCHER_STATES:
            cdr_nodi_exit_t_issues.append(f"CDR-nodi-06: invalid stage {self.code_runner_nodi_stage}")
        return len(cdr_nodi_exit_t_issues) == 0, cdr_nodi_exit_t_issues


class CodeRunnerNotificationDispatcherExitTraceProcessor:
    """Alert & Notification Dispatcher processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 165
    CDR_EXIT_TRACE_FACTOR = 1.15

    def __init__(self):
        self._cdr_nodi_exit_t_registry: Dict[str, CodeRunnerNotificationDispatcherExitTraceRecord] = {}
        self._cdr_nodi_exit_t_audit: List[str] = []

    def upsert_exit_trace_nodi(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerNotificationDispatcherExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in notification_dispatcher."""
        cdr_nodi_exit_t_rec = CodeRunnerNotificationDispatcherExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_nodi_stage=stage,
            peak_kb_nodi=float(value),
        )
        self._cdr_nodi_exit_t_registry[rec_id] = cdr_nodi_exit_t_rec
        self._cdr_nodi_exit_t_audit.append(f"CDR:nodi:ExitTrace:{rec_id}={value:.2f}")
        return cdr_nodi_exit_t_rec

    def quantiles_exit_trace_band(self, cdr_nodi_exit_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitTrace peak_kb."""
        if not cdr_nodi_exit_t_values:
            return {"entity": "ExitTrace", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_nodi_exit_t_sorted = sorted(round(v * self.CDR_EXIT_TRACE_FACTOR + 4.5, 4) for v in cdr_nodi_exit_t_values)
        cdr_nodi_exit_t_k = len(cdr_nodi_exit_t_sorted) - 1
        cdr_nodi_exit_t_p25 = cdr_nodi_exit_t_sorted[int(0.25 * cdr_nodi_exit_t_k)]
        cdr_nodi_exit_t_p50 = cdr_nodi_exit_t_sorted[int(0.50 * cdr_nodi_exit_t_k)]
        cdr_nodi_exit_t_p90 = cdr_nodi_exit_t_sorted[int(0.90 * cdr_nodi_exit_t_k)]
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "p25": cdr_nodi_exit_t_p25,
            "p50": cdr_nodi_exit_t_p50,
            "p90": cdr_nodi_exit_t_p90,
        }

    def filter_exit_trace_above_nodi(self, min_peak_kb: float = 18.5) -> List[CodeRunnerNotificationDispatcherExitTraceRecord]:
        """Return ExitTrace records in notification_dispatcher where peak_kb_nodi >= threshold."""
        return [r for r in self._cdr_nodi_exit_t_registry.values() if r.peak_kb_nodi >= min_peak_kb]

    def export_exit_trace_snapshot_nodi(self) -> str:
        """Serialize ExitTrace notification_dispatcher registry state as JSON snapshot."""
        cdr_nodi_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_nodi_stage,
                "peak_kb": r.peak_kb_nodi,
                "score": r.compute_exit_trace_score_nodi(),
            }
            for r in self._cdr_nodi_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "notification_dispatcher", "entity": "ExitTrace", "rows": cdr_nodi_exit_t_rows}, indent=2)
