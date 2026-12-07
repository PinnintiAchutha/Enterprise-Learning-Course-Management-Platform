"""Enterprise LMS Code Runner: Domain Event Bus Subscriber.

Domain Code: CDR | Module: code_runner.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
CDR_EVENT_BUS_SUBSCRIBER_SEED = 172
CDR_EVENT_BUS_SUBSCRIBER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_EVENT_BUS_SUBSCRIBER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerEventBusSubscriberDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.47
    peak_kb: float = 2.1
    pass_ratio: float = 92.0
    ast_nodes: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_event_bus_subscriber_172"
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

class CodeRunnerEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Code Runner (CDR)."""

    def __init__(self, capacity: int = 272):
        self.capacity = capacity
        self._code_runner_event_bus_subscriber_items: Dict[str, CodeRunnerEventBusSubscriberDescriptor] = {}
        self._code_runner_event_bus_subscriber_events: List[str] = []

    def register_ast_sandbox_cdr(self, item: CodeRunnerEventBusSubscriberDescriptor) -> CodeRunnerEventBusSubscriberDescriptor:
        """Register AstSandbox descriptor inside Code Runner event_bus_subscriber."""
        uid = item.code_runner_uid
        self._code_runner_event_bus_subscriber_items[uid] = item
        self._code_runner_event_bus_subscriber_events.append(f"CDR:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_memory_limit_cdr(self) -> Dict[str, Any]:
        """Summarize cpu_millis and peak_kb across registered MemoryLimit records."""
        items = list(self._code_runner_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "code_runner", "archetype": "event_bus_subscriber", "count": 0, "cpu_millis_avg": 0.0}
        avg_m0 = sum(getattr(it, "cpu_millis", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peak_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "code_runner",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "cpu_millis_avg": round(avg_m0, 4),
            "peak_kb_avg": round(avg_m1, 4),
        }

@dataclass
class CodeRunnerEventBusSubscriberAstSandboxRecord:
    """Domain Event Bus Subscriber record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_evbusu_stage: str = "PARSED"
    cpu_millis_evbusu: float = 27.6
    cdr_evbusu_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "evbusu", "ast_sandbox"])
    cdr_evbusu_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_evbusu(self, weight: float = 1.02) -> float:
        """Evaluate evbusu weighted cpu_millis score for AstSandbox."""
        cdr_evbusu_ast_sa_raw = (self.cpu_millis_evbusu * weight) + 4.6
        cdr_evbusu_ast_sa_clamped = max(23.0, min(72.0, cdr_evbusu_ast_sa_raw))
        return round(cdr_evbusu_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox event_bus_subscriber invariants and cpu_millis bounds [23.0, 72.0]."""
        cdr_evbusu_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_evbusu_ast_sa_issues.append("CDR-evbusu-01: missing ast_sandbox_id")
        if self.cpu_millis_evbusu < 23.0 or self.cpu_millis_evbusu > 72.0:
            cdr_evbusu_ast_sa_issues.append(f"CDR-evbusu-01: cpu_millis={self.cpu_millis_evbusu} outside [23.0, 72.0]")
        if self.code_runner_evbusu_stage not in CDR_EVENT_BUS_SUBSCRIBER_STATES:
            cdr_evbusu_ast_sa_issues.append(f"CDR-evbusu-01: invalid stage {self.code_runner_evbusu_stage}")
        return len(cdr_evbusu_ast_sa_issues) == 0, cdr_evbusu_ast_sa_issues


class CodeRunnerEventBusSubscriberAstSandboxProcessor:
    """Domain Event Bus Subscriber processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 72
    CDR_AST_SANDBOX_FACTOR = 1.02

    def __init__(self):
        self._cdr_evbusu_ast_sa_registry: Dict[str, CodeRunnerEventBusSubscriberAstSandboxRecord] = {}
        self._cdr_evbusu_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_evbusu(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerEventBusSubscriberAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in event_bus_subscriber."""
        cdr_evbusu_ast_sa_rec = CodeRunnerEventBusSubscriberAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_evbusu_stage=stage,
            cpu_millis_evbusu=float(value),
        )
        self._cdr_evbusu_ast_sa_registry[rec_id] = cdr_evbusu_ast_sa_rec
        self._cdr_evbusu_ast_sa_audit.append(f"CDR:evbusu:AstSandbox:{rec_id}={value:.2f}")
        return cdr_evbusu_ast_sa_rec

    def audit_ast_sandbox_drift(self, cdr_evbusu_ast_sa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstSandbox threshold drift and integrity digest."""
        cdr_evbusu_ast_sa_breaches = [x for x in cdr_evbusu_ast_sa_obs if x < 23.0 or x > 72.0]
        cdr_evbusu_ast_sa_digest_src = f"CDR:evbusu:AstSandbox:{len(cdr_evbusu_ast_sa_obs)}:{len(cdr_evbusu_ast_sa_breaches)}"
        cdr_evbusu_ast_sa_digest = hashlib.sha256(cdr_evbusu_ast_sa_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_evbusu_ast_sa_ratio = round(len(cdr_evbusu_ast_sa_breaches) / float(len(cdr_evbusu_ast_sa_obs)), 4) if cdr_evbusu_ast_sa_obs else 0.0
        return {
            "entity": "AstSandbox",
            "total": len(cdr_evbusu_ast_sa_obs),
            "breaches": len(cdr_evbusu_ast_sa_breaches),
            "breach_ratio": cdr_evbusu_ast_sa_ratio,
            "digest": cdr_evbusu_ast_sa_digest,
        }

    def filter_ast_sandbox_above_evbusu(self, min_cpu_millis: float = 23.0) -> List[CodeRunnerEventBusSubscriberAstSandboxRecord]:
        """Return AstSandbox records in event_bus_subscriber where cpu_millis_evbusu >= threshold."""
        return [r for r in self._cdr_evbusu_ast_sa_registry.values() if r.cpu_millis_evbusu >= min_cpu_millis]

    def export_ast_sandbox_snapshot_evbusu(self) -> str:
        """Serialize AstSandbox event_bus_subscriber registry state as JSON snapshot."""
        cdr_evbusu_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_evbusu_stage,
                "cpu_millis": r.cpu_millis_evbusu,
                "score": r.compute_ast_sandbox_score_evbusu(),
            }
            for r in self._cdr_evbusu_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "event_bus_subscriber", "entity": "AstSandbox", "rows": cdr_evbusu_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerEventBusSubscriberMemoryLimitRecord:
    """Domain Event Bus Subscriber record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_evbusu_stage: str = "SANDBOXED"
    peak_kb_evbusu: float = 12.0
    cdr_evbusu_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "evbusu", "memory_limit"])
    cdr_evbusu_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_evbusu(self, weight: float = 1.19) -> float:
        """Evaluate evbusu weighted peak_kb score for MemoryLimit."""
        cdr_evbusu_memory_raw = (self.peak_kb_evbusu * weight) + 3.0
        cdr_evbusu_memory_clamped = max(9.0, min(101.0, cdr_evbusu_memory_raw))
        return round(cdr_evbusu_memory_clamped, 4)

    def validate_memory_limit_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit event_bus_subscriber invariants and peak_kb bounds [9.0, 101.0]."""
        cdr_evbusu_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_evbusu_memory_issues.append("CDR-evbusu-02: missing memory_limit_id")
        if self.peak_kb_evbusu < 9.0 or self.peak_kb_evbusu > 101.0:
            cdr_evbusu_memory_issues.append(f"CDR-evbusu-02: peak_kb={self.peak_kb_evbusu} outside [9.0, 101.0]")
        if self.code_runner_evbusu_stage not in CDR_EVENT_BUS_SUBSCRIBER_STATES:
            cdr_evbusu_memory_issues.append(f"CDR-evbusu-02: invalid stage {self.code_runner_evbusu_stage}")
        return len(cdr_evbusu_memory_issues) == 0, cdr_evbusu_memory_issues


class CodeRunnerEventBusSubscriberMemoryLimitProcessor:
    """Domain Event Bus Subscriber processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 101
    CDR_MEMORY_LIMIT_FACTOR = 1.19

    def __init__(self):
        self._cdr_evbusu_memory_registry: Dict[str, CodeRunnerEventBusSubscriberMemoryLimitRecord] = {}
        self._cdr_evbusu_memory_audit: List[str] = []

    def upsert_memory_limit_evbusu(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerEventBusSubscriberMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in event_bus_subscriber."""
        cdr_evbusu_memory_rec = CodeRunnerEventBusSubscriberMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_evbusu_stage=stage,
            peak_kb_evbusu=float(value),
        )
        self._cdr_evbusu_memory_registry[rec_id] = cdr_evbusu_memory_rec
        self._cdr_evbusu_memory_audit.append(f"CDR:evbusu:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_evbusu_memory_rec

    def entropy_memory_limit_buckets(self, cdr_evbusu_memory_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MemoryLimit."""
        if not cdr_evbusu_memory_points:
            return {"entity": "MemoryLimit", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        cdr_evbusu_memory_lo, cdr_evbusu_memory_hi = min(cdr_evbusu_memory_points), max(cdr_evbusu_memory_points)
        cdr_evbusu_memory_span = (cdr_evbusu_memory_hi - cdr_evbusu_memory_lo) or 1.0
        cdr_evbusu_memory_hist = [0] * bins
        for cdr_evbusu_memory_p in cdr_evbusu_memory_points:
            cdr_evbusu_memory_bi = min(bins - 1, int(((cdr_evbusu_memory_p - cdr_evbusu_memory_lo) / cdr_evbusu_memory_span) * bins))
            cdr_evbusu_memory_hist[cdr_evbusu_memory_bi] += 1
        cdr_evbusu_memory_tot = float(len(cdr_evbusu_memory_points))
        cdr_evbusu_memory_ent = -sum((c / cdr_evbusu_memory_tot) * math.log2(c / cdr_evbusu_memory_tot) for c in cdr_evbusu_memory_hist if c > 0)
        return {
            "entity": "MemoryLimit",
            "bins": cdr_evbusu_memory_hist,
            "entropy": round(cdr_evbusu_memory_ent, 4),
        }

    def filter_memory_limit_above_evbusu(self, min_peak_kb: float = 12.5) -> List[CodeRunnerEventBusSubscriberMemoryLimitRecord]:
        """Return MemoryLimit records in event_bus_subscriber where peak_kb_evbusu >= threshold."""
        return [r for r in self._cdr_evbusu_memory_registry.values() if r.peak_kb_evbusu >= min_peak_kb]

    def export_memory_limit_snapshot_evbusu(self) -> str:
        """Serialize MemoryLimit event_bus_subscriber registry state as JSON snapshot."""
        cdr_evbusu_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_evbusu_stage,
                "peak_kb": r.peak_kb_evbusu,
                "score": r.compute_memory_limit_score_evbusu(),
            }
            for r in self._cdr_evbusu_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "event_bus_subscriber", "entity": "MemoryLimit", "rows": cdr_evbusu_memory_rows}, indent=2)

@dataclass
class CodeRunnerEventBusSubscriberTestHarnessRecord:
    """Domain Event Bus Subscriber record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_evbusu_stage: str = "EXECUTED"
    pass_ratio_evbusu: float = 21.4
    cdr_evbusu_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "evbusu", "test_harness"])
    cdr_evbusu_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_evbusu(self, weight: float = 1.36) -> float:
        """Evaluate evbusu weighted pass_ratio score for TestHarness."""
        cdr_evbusu_test_h_raw = (self.pass_ratio_evbusu * weight) + 1.4
        cdr_evbusu_test_h_clamped = max(20.0, min(130.0, cdr_evbusu_test_h_raw))
        return round(cdr_evbusu_test_h_clamped, 4)

    def validate_test_harness_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness event_bus_subscriber invariants and pass_ratio bounds [20.0, 130.0]."""
        cdr_evbusu_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_evbusu_test_h_issues.append("CDR-evbusu-03: missing test_harness_id")
        if self.pass_ratio_evbusu < 20.0 or self.pass_ratio_evbusu > 130.0:
            cdr_evbusu_test_h_issues.append(f"CDR-evbusu-03: pass_ratio={self.pass_ratio_evbusu} outside [20.0, 130.0]")
        if self.code_runner_evbusu_stage not in CDR_EVENT_BUS_SUBSCRIBER_STATES:
            cdr_evbusu_test_h_issues.append(f"CDR-evbusu-03: invalid stage {self.code_runner_evbusu_stage}")
        return len(cdr_evbusu_test_h_issues) == 0, cdr_evbusu_test_h_issues


class CodeRunnerEventBusSubscriberTestHarnessProcessor:
    """Domain Event Bus Subscriber processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 130
    CDR_TEST_HARNESS_FACTOR = 1.36

    def __init__(self):
        self._cdr_evbusu_test_h_registry: Dict[str, CodeRunnerEventBusSubscriberTestHarnessRecord] = {}
        self._cdr_evbusu_test_h_audit: List[str] = []

    def upsert_test_harness_evbusu(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerEventBusSubscriberTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in event_bus_subscriber."""
        cdr_evbusu_test_h_rec = CodeRunnerEventBusSubscriberTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_evbusu_stage=stage,
            pass_ratio_evbusu=float(value),
        )
        self._cdr_evbusu_test_h_registry[rec_id] = cdr_evbusu_test_h_rec
        self._cdr_evbusu_test_h_audit.append(f"CDR:evbusu:TestHarness:{rec_id}={value:.2f}")
        return cdr_evbusu_test_h_rec

    def evaluate_test_harness_cohort(self, cdr_evbusu_test_h_samples: List[float]) -> Dict[str, Any]:
        """Compute TestHarness cohort dispersion and z-score outlier count."""
        if not cdr_evbusu_test_h_samples:
            return {"entity": "TestHarness", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_evbusu_test_h_scaled = [round((v * self.CDR_TEST_HARNESS_FACTOR) + 1.4, 4) for v in cdr_evbusu_test_h_samples]
        cdr_evbusu_test_h_n = len(cdr_evbusu_test_h_scaled)
        cdr_evbusu_test_h_mean = sum(cdr_evbusu_test_h_scaled) / float(cdr_evbusu_test_h_n)
        cdr_evbusu_test_h_var = sum((x - cdr_evbusu_test_h_mean) ** 2 for x in cdr_evbusu_test_h_scaled) / float(cdr_evbusu_test_h_n)
        cdr_evbusu_test_h_std = math.sqrt(cdr_evbusu_test_h_var) or 1e-6
        cdr_evbusu_test_h_outliers = sum(1 for x in cdr_evbusu_test_h_scaled if abs(x - cdr_evbusu_test_h_mean) > 2.0 * cdr_evbusu_test_h_std)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "count": cdr_evbusu_test_h_n,
            "mean": round(cdr_evbusu_test_h_mean, 4),
            "std_dev": round(cdr_evbusu_test_h_std, 4),
            "outliers": cdr_evbusu_test_h_outliers,
        }

    def filter_test_harness_above_evbusu(self, min_pass_ratio: float = 27.0) -> List[CodeRunnerEventBusSubscriberTestHarnessRecord]:
        """Return TestHarness records in event_bus_subscriber where pass_ratio_evbusu >= threshold."""
        return [r for r in self._cdr_evbusu_test_h_registry.values() if r.pass_ratio_evbusu >= min_pass_ratio]

    def export_test_harness_snapshot_evbusu(self) -> str:
        """Serialize TestHarness event_bus_subscriber registry state as JSON snapshot."""
        cdr_evbusu_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_evbusu_stage,
                "pass_ratio": r.pass_ratio_evbusu,
                "score": r.compute_test_harness_score_evbusu(),
            }
            for r in self._cdr_evbusu_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "event_bus_subscriber", "entity": "TestHarness", "rows": cdr_evbusu_test_h_rows}, indent=2)

@dataclass
class CodeRunnerEventBusSubscriberStdoutCaptureRecord:
    """Domain Event Bus Subscriber record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_evbusu_stage: str = "GRADED"
    ast_nodes_evbusu: float = 10.5
    cdr_evbusu_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "evbusu", "stdout_capture"])
    cdr_evbusu_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_evbusu(self, weight: float = 1.53) -> float:
        """Evaluate evbusu weighted ast_nodes score for StdoutCapture."""
        cdr_evbusu_stdout_raw = (self.ast_nodes_evbusu * weight) + 4.5
        cdr_evbusu_stdout_clamped = max(6.0, min(159.0, cdr_evbusu_stdout_raw))
        return round(cdr_evbusu_stdout_clamped, 4)

    def validate_stdout_capture_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture event_bus_subscriber invariants and ast_nodes bounds [6.0, 159.0]."""
        cdr_evbusu_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_evbusu_stdout_issues.append("CDR-evbusu-04: missing stdout_capture_id")
        if self.ast_nodes_evbusu < 6.0 or self.ast_nodes_evbusu > 159.0:
            cdr_evbusu_stdout_issues.append(f"CDR-evbusu-04: ast_nodes={self.ast_nodes_evbusu} outside [6.0, 159.0]")
        if self.code_runner_evbusu_stage not in CDR_EVENT_BUS_SUBSCRIBER_STATES:
            cdr_evbusu_stdout_issues.append(f"CDR-evbusu-04: invalid stage {self.code_runner_evbusu_stage}")
        return len(cdr_evbusu_stdout_issues) == 0, cdr_evbusu_stdout_issues


class CodeRunnerEventBusSubscriberStdoutCaptureProcessor:
    """Domain Event Bus Subscriber processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 159
    CDR_STDOUT_CAPTURE_FACTOR = 1.53

    def __init__(self):
        self._cdr_evbusu_stdout_registry: Dict[str, CodeRunnerEventBusSubscriberStdoutCaptureRecord] = {}
        self._cdr_evbusu_stdout_audit: List[str] = []

    def upsert_stdout_capture_evbusu(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerEventBusSubscriberStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in event_bus_subscriber."""
        cdr_evbusu_stdout_rec = CodeRunnerEventBusSubscriberStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_evbusu_stage=stage,
            ast_nodes_evbusu=float(value),
        )
        self._cdr_evbusu_stdout_registry[rec_id] = cdr_evbusu_stdout_rec
        self._cdr_evbusu_stdout_audit.append(f"CDR:evbusu:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_evbusu_stdout_rec

    def smooth_stdout_capture_series(self, cdr_evbusu_stdout_series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over StdoutCapture ast_nodes time series."""
        if not cdr_evbusu_stdout_series:
            return {"entity": "StdoutCapture", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        cdr_evbusu_stdout_ema = cdr_evbusu_stdout_series[0] * self.CDR_STDOUT_CAPTURE_FACTOR
        cdr_evbusu_stdout_prev = cdr_evbusu_stdout_ema
        for cdr_evbusu_stdout_pt in cdr_evbusu_stdout_series[1:]:
            cdr_evbusu_stdout_prev = cdr_evbusu_stdout_ema
            cdr_evbusu_stdout_adj = (cdr_evbusu_stdout_pt * self.CDR_STDOUT_CAPTURE_FACTOR) + 4.5
            cdr_evbusu_stdout_ema = (alpha * cdr_evbusu_stdout_adj) + ((1.0 - alpha) * cdr_evbusu_stdout_ema)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "ema": round(cdr_evbusu_stdout_ema, 4),
            "slope": round(cdr_evbusu_stdout_ema - cdr_evbusu_stdout_prev, 4),
        }

    def filter_stdout_capture_above_evbusu(self, min_ast_nodes: float = 16.5) -> List[CodeRunnerEventBusSubscriberStdoutCaptureRecord]:
        """Return StdoutCapture records in event_bus_subscriber where ast_nodes_evbusu >= threshold."""
        return [r for r in self._cdr_evbusu_stdout_registry.values() if r.ast_nodes_evbusu >= min_ast_nodes]

    def export_stdout_capture_snapshot_evbusu(self) -> str:
        """Serialize StdoutCapture event_bus_subscriber registry state as JSON snapshot."""
        cdr_evbusu_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_evbusu_stage,
                "ast_nodes": r.ast_nodes_evbusu,
                "score": r.compute_stdout_capture_score_evbusu(),
            }
            for r in self._cdr_evbusu_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "event_bus_subscriber", "entity": "StdoutCapture", "rows": cdr_evbusu_stdout_rows}, indent=2)

@dataclass
class CodeRunnerEventBusSubscriberRuntimeQuotaRecord:
    """Domain Event Bus Subscriber record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_evbusu_stage: str = "PARSED"
    cpu_millis_evbusu: float = 19.9
    cdr_evbusu_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "evbusu", "runtime_quota"])
    cdr_evbusu_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_evbusu(self, weight: float = 1.7) -> float:
        """Evaluate evbusu weighted cpu_millis score for RuntimeQuota."""
        cdr_evbusu_runtim_raw = (self.cpu_millis_evbusu * weight) + 2.9
        cdr_evbusu_runtim_clamped = max(17.0, min(188.0, cdr_evbusu_runtim_raw))
        return round(cdr_evbusu_runtim_clamped, 4)

    def validate_runtime_quota_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota event_bus_subscriber invariants and cpu_millis bounds [17.0, 188.0]."""
        cdr_evbusu_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_evbusu_runtim_issues.append("CDR-evbusu-05: missing runtime_quota_id")
        if self.cpu_millis_evbusu < 17.0 or self.cpu_millis_evbusu > 188.0:
            cdr_evbusu_runtim_issues.append(f"CDR-evbusu-05: cpu_millis={self.cpu_millis_evbusu} outside [17.0, 188.0]")
        if self.code_runner_evbusu_stage not in CDR_EVENT_BUS_SUBSCRIBER_STATES:
            cdr_evbusu_runtim_issues.append(f"CDR-evbusu-05: invalid stage {self.code_runner_evbusu_stage}")
        return len(cdr_evbusu_runtim_issues) == 0, cdr_evbusu_runtim_issues


class CodeRunnerEventBusSubscriberRuntimeQuotaProcessor:
    """Domain Event Bus Subscriber processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 188
    CDR_RUNTIME_QUOTA_FACTOR = 1.7

    def __init__(self):
        self._cdr_evbusu_runtim_registry: Dict[str, CodeRunnerEventBusSubscriberRuntimeQuotaRecord] = {}
        self._cdr_evbusu_runtim_audit: List[str] = []

    def upsert_runtime_quota_evbusu(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerEventBusSubscriberRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in event_bus_subscriber."""
        cdr_evbusu_runtim_rec = CodeRunnerEventBusSubscriberRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_evbusu_stage=stage,
            cpu_millis_evbusu=float(value),
        )
        self._cdr_evbusu_runtim_registry[rec_id] = cdr_evbusu_runtim_rec
        self._cdr_evbusu_runtim_audit.append(f"CDR:evbusu:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_evbusu_runtim_rec

    def quantiles_runtime_quota_band(self, cdr_evbusu_runtim_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RuntimeQuota cpu_millis."""
        if not cdr_evbusu_runtim_values:
            return {"entity": "RuntimeQuota", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_evbusu_runtim_sorted = sorted(round(v * self.CDR_RUNTIME_QUOTA_FACTOR + 2.9, 4) for v in cdr_evbusu_runtim_values)
        cdr_evbusu_runtim_k = len(cdr_evbusu_runtim_sorted) - 1
        cdr_evbusu_runtim_p25 = cdr_evbusu_runtim_sorted[int(0.25 * cdr_evbusu_runtim_k)]
        cdr_evbusu_runtim_p50 = cdr_evbusu_runtim_sorted[int(0.50 * cdr_evbusu_runtim_k)]
        cdr_evbusu_runtim_p90 = cdr_evbusu_runtim_sorted[int(0.90 * cdr_evbusu_runtim_k)]
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "p25": cdr_evbusu_runtim_p25,
            "p50": cdr_evbusu_runtim_p50,
            "p90": cdr_evbusu_runtim_p90,
        }

    def filter_runtime_quota_above_evbusu(self, min_cpu_millis: float = 31.0) -> List[CodeRunnerEventBusSubscriberRuntimeQuotaRecord]:
        """Return RuntimeQuota records in event_bus_subscriber where cpu_millis_evbusu >= threshold."""
        return [r for r in self._cdr_evbusu_runtim_registry.values() if r.cpu_millis_evbusu >= min_cpu_millis]

    def export_runtime_quota_snapshot_evbusu(self) -> str:
        """Serialize RuntimeQuota event_bus_subscriber registry state as JSON snapshot."""
        cdr_evbusu_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_evbusu_stage,
                "cpu_millis": r.cpu_millis_evbusu,
                "score": r.compute_runtime_quota_score_evbusu(),
            }
            for r in self._cdr_evbusu_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "event_bus_subscriber", "entity": "RuntimeQuota", "rows": cdr_evbusu_runtim_rows}, indent=2)

@dataclass
class CodeRunnerEventBusSubscriberExitTraceRecord:
    """Domain Event Bus Subscriber record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_evbusu_stage: str = "SANDBOXED"
    peak_kb_evbusu: float = 4.3
    cdr_evbusu_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "evbusu", "exit_trace"])
    cdr_evbusu_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_evbusu(self, weight: float = 1.02) -> float:
        """Evaluate evbusu weighted peak_kb score for ExitTrace."""
        cdr_evbusu_exit_t_raw = (self.peak_kb_evbusu * weight) + 1.3
        cdr_evbusu_exit_t_clamped = max(3.0, min(67.0, cdr_evbusu_exit_t_raw))
        return round(cdr_evbusu_exit_t_clamped, 4)

    def validate_exit_trace_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace event_bus_subscriber invariants and peak_kb bounds [3.0, 67.0]."""
        cdr_evbusu_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_evbusu_exit_t_issues.append("CDR-evbusu-06: missing exit_trace_id")
        if self.peak_kb_evbusu < 3.0 or self.peak_kb_evbusu > 67.0:
            cdr_evbusu_exit_t_issues.append(f"CDR-evbusu-06: peak_kb={self.peak_kb_evbusu} outside [3.0, 67.0]")
        if self.code_runner_evbusu_stage not in CDR_EVENT_BUS_SUBSCRIBER_STATES:
            cdr_evbusu_exit_t_issues.append(f"CDR-evbusu-06: invalid stage {self.code_runner_evbusu_stage}")
        return len(cdr_evbusu_exit_t_issues) == 0, cdr_evbusu_exit_t_issues


class CodeRunnerEventBusSubscriberExitTraceProcessor:
    """Domain Event Bus Subscriber processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 67
    CDR_EXIT_TRACE_FACTOR = 1.02

    def __init__(self):
        self._cdr_evbusu_exit_t_registry: Dict[str, CodeRunnerEventBusSubscriberExitTraceRecord] = {}
        self._cdr_evbusu_exit_t_audit: List[str] = []

    def upsert_exit_trace_evbusu(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerEventBusSubscriberExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in event_bus_subscriber."""
        cdr_evbusu_exit_t_rec = CodeRunnerEventBusSubscriberExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_evbusu_stage=stage,
            peak_kb_evbusu=float(value),
        )
        self._cdr_evbusu_exit_t_registry[rec_id] = cdr_evbusu_exit_t_rec
        self._cdr_evbusu_exit_t_audit.append(f"CDR:evbusu:ExitTrace:{rec_id}={value:.2f}")
        return cdr_evbusu_exit_t_rec

    def audit_exit_trace_drift(self, cdr_evbusu_exit_t_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExitTrace threshold drift and integrity digest."""
        cdr_evbusu_exit_t_breaches = [x for x in cdr_evbusu_exit_t_obs if x < 3.0 or x > 67.0]
        cdr_evbusu_exit_t_digest_src = f"CDR:evbusu:ExitTrace:{len(cdr_evbusu_exit_t_obs)}:{len(cdr_evbusu_exit_t_breaches)}"
        cdr_evbusu_exit_t_digest = hashlib.sha256(cdr_evbusu_exit_t_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_evbusu_exit_t_ratio = round(len(cdr_evbusu_exit_t_breaches) / float(len(cdr_evbusu_exit_t_obs)), 4) if cdr_evbusu_exit_t_obs else 0.0
        return {
            "entity": "ExitTrace",
            "total": len(cdr_evbusu_exit_t_obs),
            "breaches": len(cdr_evbusu_exit_t_breaches),
            "breach_ratio": cdr_evbusu_exit_t_ratio,
            "digest": cdr_evbusu_exit_t_digest,
        }

    def filter_exit_trace_above_evbusu(self, min_peak_kb: float = 20.5) -> List[CodeRunnerEventBusSubscriberExitTraceRecord]:
        """Return ExitTrace records in event_bus_subscriber where peak_kb_evbusu >= threshold."""
        return [r for r in self._cdr_evbusu_exit_t_registry.values() if r.peak_kb_evbusu >= min_peak_kb]

    def export_exit_trace_snapshot_evbusu(self) -> str:
        """Serialize ExitTrace event_bus_subscriber registry state as JSON snapshot."""
        cdr_evbusu_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_evbusu_stage,
                "peak_kb": r.peak_kb_evbusu,
                "score": r.compute_exit_trace_score_evbusu(),
            }
            for r in self._cdr_evbusu_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "event_bus_subscriber", "entity": "ExitTrace", "rows": cdr_evbusu_exit_t_rows}, indent=2)
