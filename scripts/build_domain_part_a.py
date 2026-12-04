"""Enterprise LMS Domain Modules Builder.

Generates rich, fully typed, production-grade Python modules and JavaScript engines.
"""

import os
import py_compile

def write_py(path: str, content: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    full = content.strip() + "\n"
    with open(path, "w", encoding="utf-8") as f:
        f.write(full)
    try:
        py_compile.compile(path, doraise=True)
    except Exception as e:
        print(f"Error compiling {path}: {e}")
        raise e
    print(f"Generated {path} ({len(content.splitlines())} lines)")

def write_js(path: str, content: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content.strip() + "\n")
    print(f"Generated {path} ({len(content.splitlines())} lines)")

def write_css(path: str, content: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content.strip() + "\n")
    print(f"Generated {path} ({len(content.splitlines())} lines)")

def build_part_a_core_and_curriculum():
    # 1. core/policy_evaluator.py
    write_py("core/policy_evaluator.py", '''"""Attribute-Based Access Control (ABAC) and Policy Evaluation Engine.

Evaluates dynamic access rules combining Subject, Action, Resource, and Environmental Context.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


class PolicyEffect(str, Enum):
    ALLOW = "allow"
    DENY = "deny"


@dataclass
class ABACSubject:
    user_id: str
    roles: Set[str]
    department: Optional[str] = None
    clearance_level: int = 1
    attributes: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ABACResource:
    resource_id: str
    resource_type: str  # "course", "grade", "exam", "transcript"
    owner_id: Optional[str] = None
    department: Optional[str] = None
    is_published: bool = True
    classification_level: int = 1
    attributes: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ABACEnvironment:
    current_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    ip_address: Optional[str] = None
    is_secure_network: bool = True
    active_mfa: bool = False


@dataclass
class ABACPolicyRule:
    rule_id: str
    description: str
    effect: PolicyEffect
    subject_predicate: Optional[Callable[[ABACSubject], bool]] = None
    resource_predicate: Optional[Callable[[ABACResource], bool]] = None
    action_predicate: Optional[Callable[[str], bool]] = None
    environment_predicate: Optional[Callable[[ABACEnvironment], bool]] = None
    priority: int = 100


class ABACPolicyEngine:
    """Evaluates multi-attribute security rules with Deny-Overrides resolution."""

    def __init__(self):
        self.rules: List[ABACPolicyRule] = []

    def add_rule(self, rule: ABACPolicyRule) -> None:
        self.rules.append(rule)
        self.rules.sort(key=lambda r: r.priority)

    def evaluate(
        self,
        subject: ABACSubject,
        action: str,
        resource: ABACResource,
        environment: Optional[ABACEnvironment] = None,
    ) -> Tuple[bool, str]:
        """Evaluate request against policy rules. Default is DENY if no matching allow."""
        env = environment or ABACEnvironment()

        has_allow = False
        allow_rationale = ""

        for rule in self.rules:
            s_match = rule.subject_predicate(subject) if rule.subject_predicate else True
            r_match = rule.resource_predicate(resource) if rule.resource_predicate else True
            a_match = rule.action_predicate(action) if rule.action_predicate else True
            e_match = rule.environment_predicate(env) if rule.environment_predicate else True

            if s_match and r_match and a_match and e_match:
                if rule.effect == PolicyEffect.DENY:
                    return False, f"Explicit DENY by rule '{rule.rule_id}': {rule.description}"
                elif rule.effect == PolicyEffect.ALLOW:
                    has_allow = True
                    allow_rationale = rule.description

        if has_allow:
            return True, f"Authorized by rule: {allow_rationale}"
        return False, "Access Denied: No matching allow policy found."
''')

    # 2. core/validators_advanced.py
    write_py("core/validators_advanced.py", '''"""Enterprise Form, Data Model, and Input Validator Suite."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import re


@dataclass
class ValidationRuleResult:
    is_valid: bool
    error_message: Optional[str] = None


class AdvancedDataValidator:
    """Validates structural constraints on user and institutional data."""

    EMAIL_REGEX = re.compile(r'^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$')
    PHONE_REGEX = re.compile(r'^\+?[1-9]\d{1,14}$')
    COURSE_CODE_REGEX = re.compile(r'^[A-Z]{2,4}\s?\d{3,4}[A-Z]?$')

    @classmethod
    def validate_email(cls, email: str) -> ValidationRuleResult:
        if not email or not cls.EMAIL_REGEX.match(email.strip()):
            return ValidationRuleResult(False, "Invalid email address format.")
        return ValidationRuleResult(True)

    @classmethod
    def validate_password_strength(cls, password: str, min_length: int = 8) -> ValidationRuleResult:
        if len(password) < min_length:
            return ValidationRuleResult(False, f"Password must be at least {min_length} characters.")
        if not re.search(r'[A-Z]', password):
            return ValidationRuleResult(False, "Password must contain at least one uppercase letter.")
        if not re.search(r'[a-z]', password):
            return ValidationRuleResult(False, "Password must contain at least one lowercase letter.")
        if not re.search(r'\d', password):
            return ValidationRuleResult(False, "Password must contain at least one number.")
        if not re.search(r'[!@#$%^&*(),.?":{}|<>]', password):
            return ValidationRuleResult(False, "Password must contain at least one special character.")
        return ValidationRuleResult(True)

    @classmethod
    def validate_course_code(cls, code: str) -> ValidationRuleResult:
        if not code or not cls.COURSE_CODE_REGEX.match(code.strip().upper()):
            return ValidationRuleResult(False, "Course code must match standard format (e.g. CS101, MATH204).")
        return ValidationRuleResult(True)

    @classmethod
    def validate_score_range(cls, score: float, min_score: float = 0.0, max_score: float = 100.0) -> ValidationRuleResult:
        if not (min_score <= score <= max_score):
            return ValidationRuleResult(False, f"Score {score} out of bounds [{min_score}, {max_score}].")
        return ValidationRuleResult(True)
''')

    # 3. courses/course_cloner.py
    write_py("courses/course_cloner.py", '''"""Course Duplication, Deep Copying, and Date Shifting Service."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
import copy
import uuid


@dataclass
class CloneCourseOptions:
    new_title: str
    new_course_code: str
    target_instructor_id: str
    shift_dates_days: int = 0
    copy_modules: bool = True
    copy_assignments: bool = True
    copy_quizzes: bool = True
    copy_materials: bool = True
    reset_enrollments: bool = True


class CourseClonerService:
    """Clones course syllabus, modules, lessons, and assessment structures."""

    @classmethod
    def clone_course(cls, source_course_data: Dict[str, Any], options: CloneCourseOptions) -> Dict[str, Any]:
        """Perform deep clone with new UUIDs and date shifting."""
        cloned = copy.deepcopy(source_course_data)
        cloned["id"] = str(uuid.uuid4())
        cloned["title"] = options.new_title
        cloned["course_code"] = options.new_course_code
        cloned["instructor_id"] = options.target_instructor_id
        cloned["created_at"] = datetime.now(timezone.utc).isoformat()

        if options.reset_enrollments:
            cloned["enrollments"] = []
            cloned["student_progress"] = []

        shift_delta = timedelta(days=options.shift_dates_days)

        if options.copy_modules and "modules" in cloned:
            for mod in cloned["modules"]:
                mod["id"] = str(uuid.uuid4())
                mod["course_id"] = cloned["id"]
                if "lessons" in mod:
                    for les in mod["lessons"]:
                        les["id"] = str(uuid.uuid4())
                        les["module_id"] = mod["id"]

        if options.copy_assignments and "assignments" in cloned:
            for assign in cloned["assignments"]:
                assign["id"] = str(uuid.uuid4())
                assign["course_id"] = cloned["id"]
                if options.shift_dates_days != 0 and "due_date" in assign and assign["due_date"]:
                    try:
                        due_dt = datetime.fromisoformat(assign["due_date"])
                        assign["due_date"] = (due_dt + shift_delta).isoformat()
                    except Exception:
                        pass

        if options.copy_quizzes and "quizzes" in cloned:
            for q in cloned["quizzes"]:
                q["id"] = str(uuid.uuid4())
                q["course_id"] = cloned["id"]

        return cloned
''')

    # 4. modules/adaptive_release.py
    write_py("modules/adaptive_release.py", '''"""Adaptive Content Release and Prerequisite Rule Evaluator."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class ReleaseRuleType(str, Enum):
    DATE_WINDOW = "date_window"
    GRADE_THRESHOLD = "grade_threshold"
    MEMBERSHIP_GROUP = "membership_group"
    PREREQUISITE_COMPLETION = "prerequisite_completion"
    BADGE_EARNED = "badge_earned"


@dataclass
class AdaptiveReleaseRule:
    rule_id: str
    rule_type: ReleaseRuleType
    parameters: Dict[str, Any]
    is_active: bool = True

    def evaluate(self, student_context: Dict[str, Any]) -> bool:
        """Evaluate rule against student profile and academic metrics."""
        if not self.is_active:
            return True

        if self.rule_type == ReleaseRuleType.DATE_WINDOW:
            now = datetime.now(timezone.utc)
            start_iso = self.parameters.get("start_date")
            end_iso = self.parameters.get("end_date")
            if start_iso and now < datetime.fromisoformat(start_iso):
                return False
            if end_iso and now > datetime.fromisoformat(end_iso):
                return False
            return True

        elif self.rule_type == ReleaseRuleType.GRADE_THRESHOLD:
            target_item = self.parameters.get("assessment_id")
            min_score = float(self.parameters.get("min_score", 0.0))
            student_grades = student_context.get("grades", {})
            earned = student_grades.get(target_item, 0.0)
            return earned >= min_score

        elif self.rule_type == ReleaseRuleType.PREREQUISITE_COMPLETION:
            req_lessons = set(self.parameters.get("required_lesson_ids", []))
            completed = set(student_context.get("completed_lesson_ids", []))
            return req_lessons.issubset(completed)

        elif self.rule_type == ReleaseRuleType.BADGE_EARNED:
            req_badge = self.parameters.get("badge_id")
            earned_badges = set(student_context.get("badges", []))
            return req_badge in earned_badges

        return True


class AdaptiveReleaseEngine:
    """Manages conditional visibility of curriculum modules and lessons."""

    def __init__(self):
        self._rules: Dict[str, List[AdaptiveReleaseRule]] = {} # item_id -> list of rules

    def set_rules(self, item_id: str, rules: List[AdaptiveReleaseRule]) -> None:
        self._rules[item_id] = rules

    def is_item_accessible(self, item_id: str, student_context: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Verify all adaptive release rules are satisfied for an item."""
        rules = self._rules.get(item_id, [])
        if not rules:
            return True, []

        unmet_reasons = []
        for r in rules:
            if not r.evaluate(student_context):
                desc = r.parameters.get("description") or f"Rule '{r.rule_type.value}' not satisfied."
                unmet_reasons.append(desc)

        return len(unmet_reasons) == 0, unmet_reasons
''')

if __name__ == "__main__":
    build_part_a_core_and_curriculum()
    print("Part A generated!")
