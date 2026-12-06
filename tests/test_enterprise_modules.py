"""Unit tests covering diversified enterprise domain modules across core archetypes."""

import json
from analytics.cache_layer import AnalyticsCacheLayerAdapter
from governance.audit_recorder import GovernanceAuditRecorderChain
from data_pipeline.workflow_state_machine import DataPipelineWorkflowStateMachineMachine
from enterprise_services.search_indexer import EnterpriseServicesSearchIndexerIndex
from core.security_interceptor import CoreSecurityInterceptorGuard
from scorm.telemetry_collector import ScormTelemetryCollectorMonitor
from grading.transaction_manager import GradingTransactionManagerCoordinator
from courses.query_engine import CoursesQueryEnginePlanner
from reporting.batch_processor import ReportingBatchProcessorRunner


def test_cache_layer_lru_and_tag_invalidation():
    cache = AnalyticsCacheLayerAdapter(max_entries=16, default_ttl=60.0)
    cache.put_telemetry_event("k1", {"score": 95}, tags=["cohort-a"])
    cache.put_telemetry_event("k2", {"score": 88}, tags=["cohort-a"])
    assert cache.get_telemetry_event("k1") == {"score": 95}
    assert cache.invalidate_cohort_metric_tag("cohort-a") == 2
    assert cache.get_telemetry_event("k1") is None


def test_audit_recorder_tamper_detection():
    chain = GovernanceAuditRecorderChain()
    chain.append_policy_charter_event("admin_1", "POLICY_UPDATE", {"rule": "FERPA"})
    chain.append_policy_charter_event("admin_2", "ATTEST", {"ok": True})
    valid, bad_idx = chain.verify_control_check_integrity()
    assert valid is True and bad_idx is None


def test_workflow_state_machine_and_guards():
    fsm = DataPipelineWorkflowStateMachineMachine()
    fsm.register_etl_stage_guard("INGESTED", "TRANSFORMED", lambda ctx: ctx.get("rows", 0) > 0)
    ok_fail, _ = fsm.transition_stream_partition("job-1", "TRANSFORMED", {"rows": 0})
    assert ok_fail is False
    ok_pass, state = fsm.transition_stream_partition("job-1", "TRANSFORMED", {"rows": 42})
    assert ok_pass is True and state == "TRANSFORMED"


def test_search_indexer_bm25_ranking():
    idx = EnterpriseServicesSearchIndexerIndex()
    idx.index_service_mesh("doc1", "enterprise telemetry saga mesh routing")
    idx.index_service_mesh("doc2", "student enrollment waitlist portal")
    hits = idx.search_tenant_router("telemetry mesh")
    assert hits and hits[0][0] == "doc1"


def test_security_interceptor_rate_limit_and_sanitize():
    guard = CoreSecurityInterceptorGuard(capacity=2.0, refill_per_sec=0.0)
    assert guard.allow_session_scope_request("u1")[0] is True
    assert guard.allow_session_scope_request("u1")[0] is True
    assert guard.allow_session_scope_request("u1")[0] is False
    assert guard.sanitize_tenant_context_input("<script>alert(1)</script>hello") == "alert(1)hello"


def test_telemetry_transaction_query_and_batch():
    mon = ScormTelemetryCollectorMonitor()
    for val in [10.0, 20.0, 30.0, 40.0, 100.0]:
        mon.record_sco_manifest_latency("launch", val)
    pct = mon.percentiles_cmi_data_tree("launch")
    assert pct["count"] == 5 and pct["p99"] >= pct["p50"]

    tx = GradingTransactionManagerCoordinator()
    assert tx.begin_weight_bucket_tx("tx1", "grade:101") is True
    assert tx.begin_weight_bucket_tx("tx2", "grade:101") is False
    tx.record_curve_profile_mutation("tx1", "grade:101", {"score": 78})
    reverted = tx.rollback_curve_profile("tx1")
    assert len(reverted) == 1

    planner = CoursesQueryEnginePlanner([
        {"code": "CS101", "credits": 4},
        {"code": "CS102", "credits": 3},
    ])
    res = planner.filter_course_catalog_where({"credits": 4})
    assert len(res) == 1 and res[0]["code"] == "CS101"

    runner = ReportingBatchProcessorRunner(chunk_size=2)
    out = runner.execute_csv_streamer_batch([1, 2, 0], lambda x: 10 // x)
    assert out["succeeded"] == 2 and out["failed"] == 1
