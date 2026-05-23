"""Statutory Educational Record Retention and Automated Purge Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class RecordCategory(str, Enum):
    TRANSCRIPT_PERMANENT = "transcript_permanent"
    GRADE_RECORDS_5YEAR = "grade_records_5year"
    ATTENDANCE_3YEAR = "attendance_3year"
    AUDIT_LOGS_7YEAR = "audit_logs_7year"
    TEMPORARY_PROCTORING_1YEAR = "temporary_proctoring_1year"


@dataclass
class RetentionPolicyRule:
    category: RecordCategory
    retention_days: int
    requires_archival_before_purge: bool = True
    legal_statute_citation: str = "FERPA 34 CFR § 99"


class RetentionPolicyEngine:
    """Applies institutional statutory retention rules to system records."""

    RULES: Dict[RecordCategory, RetentionPolicyRule] = {
        RecordCategory.TRANSCRIPT_PERMANENT: RetentionPolicyRule(RecordCategory.TRANSCRIPT_PERMANENT, -1, True, "Permanent Archive"),
        RecordCategory.GRADE_RECORDS_5YEAR: RetentionPolicyRule(RecordCategory.GRADE_RECORDS_5YEAR, 5 * 365, True, "FERPA Rule 12"),
        RecordCategory.ATTENDANCE_3YEAR: RetentionPolicyRule(RecordCategory.ATTENDANCE_3YEAR, 3 * 365, True, "Statutory Education Code"),
        RecordCategory.AUDIT_LOGS_7YEAR: RetentionPolicyRule(RecordCategory.AUDIT_LOGS_7YEAR, 7 * 365, True, "SOC 2 Type II / ISO 27001"),
        RecordCategory.TEMPORARY_PROCTORING_1YEAR: RetentionPolicyRule(RecordCategory.TEMPORARY_PROCTORING_1YEAR, 365, False, "Privacy Minimization"),
    }

    @classmethod
    def is_eligible_for_purge(cls, category: RecordCategory, record_date: datetime) -> Tuple[bool, Optional[str]]:
        rule = cls.RULES.get(category)
        if not rule or rule.retention_days < 0:
            return False, "Record is designated for permanent retention."

        cutoff = datetime.now(timezone.utc) - timedelta(days=rule.retention_days)
        if record_date < cutoff:
            return True, f"Eligible for statutory purge under {rule.legal_statute_citation}."
        return False, "Record remains within mandatory retention window."
