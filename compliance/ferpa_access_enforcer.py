"""FERPA Compliance Enforcer and Student Privacy Access Controller.

Implements Family Educational Rights and Privacy Act (FERPA) 34 CFR Part 99 rules:
1. Legitimate Educational Interest (LEI) verification
2. Directory Information disclosure blocks
3. Consent-based third party disclosures
4. Audit logging of student record access
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Set


class EducationalNeedToKnow(str, Enum):
    INSTRUCTOR_ASSIGNED = "instructor_assigned"
    ACADEMIC_ADVISOR = "academic_advisor"
    DEAN_OR_REGISTRAR = "dean_or_registrar"
    CAMPUS_SECURITY = "campus_security"
    FINANCIAL_AID = "financial_aid"
    NO_LEGITIMATE_INTEREST = "none"


@dataclass
class StudentPrivacyPreference:
    """FERPA directory information restriction preferences."""
    student_id: str
    block_directory_info: bool = False
    allow_parental_access: bool = False
    opt_out_marketing: bool = True
    authorized_third_parties: Set[str] = field(default_factory=set)


class FERPAAccessEnforcer:
    """Evaluates whether an actor has legal standing to view student educational records."""

    def __init__(self):
        self._preferences: Dict[str, StudentPrivacyPreference] = {}
        self._access_logs: List[Dict[str, Any]] = []

    def set_student_preferences(self, pref: StudentPrivacyPreference) -> None:
        self._preferences[pref.student_id] = pref

    def evaluate_access_request(
        self,
        actor_id: str,
        actor_role: str,
        student_id: str,
        record_type: str, # "grades", "directory", "health", "disciplinary"
        need_to_know: EducationalNeedToKnow,
    ) -> Tuple[bool, str]:
        """Verify legal authority to access educational record under FERPA."""
        # Self access is always granted
        if actor_id == student_id:
            self._log_access(actor_id, student_id, record_type, True, "Self access")
            return True, "Authorized: Self access"

        pref = self._preferences.get(student_id, StudentPrivacyPreference(student_id=student_id))

        if record_type == "directory":
            if pref.block_directory_info and need_to_know == EducationalNeedToKnow.NO_LEGITIMATE_INTEREST:
                self._log_access(actor_id, student_id, record_type, False, "FERPA Directory Block Active")
                return False, "Denied: Student has placed a strict FERPA Directory Information block."
            return True, "Authorized: Public Directory Information"

        # Legitimate Educational Interest checks for sensitive records (grades, transcripts)
        if actor_role in ("admin", "registrar"):
            self._log_access(actor_id, student_id, record_type, True, "Registrar authority")
            return True, "Authorized: Institutional Official / Registrar"

        if actor_role == "instructor" and need_to_know == EducationalNeedToKnow.INSTRUCTOR_ASSIGNED:
            self._log_access(actor_id, student_id, record_type, True, "Assigned Instructor")
            return True, "Authorized: Legitimate Educational Interest"

        if actor_id in pref.authorized_third_parties:
            self._log_access(actor_id, student_id, record_type, True, "Student Consent Granted")
            return True, "Authorized: Explicit Student Consent on file"

        self._log_access(actor_id, student_id, record_type, False, "No Legitimate Educational Interest")
        return False, "Denied: Lack of verified Legitimate Educational Interest under 34 CFR § 99.31."

    def _log_access(self, actor_id: str, student_id: str, record_type: str, granted: bool, rationale: str) -> None:
        """Maintain statutory FERPA access disclosure ledger."""
        self._access_logs.append({
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "actor_id": actor_id,
            "student_id": student_id,
            "record_type": record_type,
            "access_granted": granted,
            "rationale": rationale,
        })
