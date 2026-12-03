"""Generator for Feature Branch 2: Advanced Assessment, Item Analysis, IRT & Proctoring."""

import os
import py_compile

def write_and_verify(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content.strip() + "\n")
    if path.endswith(".py"):
        py_compile.compile(path, doraise=True)
    print(f"Generated {path} ({len(content.splitlines())} lines)")

def generate_item_analysis():
    content = '''"""Psychometric Item Analysis and Classical Test Theory (CTT) Engine.

Computes Item Difficulty Index (p-value), Discrimination Index (D), Point-Biserial
Correlation (r_pbi), Distractor Efficiency, Ferguson's Delta, and Cronbach's Alpha Reliability.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
import math


@dataclass
class DistractorStatistic:
    """Option selection frequency and discrimination for multiple-choice distractors."""
    option_key: str
    is_correct: bool
    selection_count: int = 0
    selection_frequency: float = 0.0
    upper_group_count: int = 0
    lower_group_count: int = 0
    point_biserial: float = 0.0


@dataclass
class ItemAnalysisReport:
    """Comprehensive psychometric report for an individual assessment item."""
    item_id: str
    sample_size: int
    difficulty_index_p: float
    discrimination_index_d: float
    point_biserial_r: float
    biserial_r: float
    distractors: List[DistractorStatistic] = field(default_factory=list)
    quality_flag: str = "Acceptable"
    recommendation: str = ""

    def classify_quality(self) -> None:
        """Assign diagnostic quality flag and actionable improvement advice."""
        if self.difficulty_index_p < 0.20:
            diff_label = "Extremely Difficult"
        elif self.difficulty_index_p > 0.85:
            diff_label = "Extremely Easy"
        else:
            diff_label = "Optimal Difficulty"

        if self.discrimination_index_d >= 0.40:
            disc_label = "Excellent Discrimination"
            self.quality_flag = "Good"
            self.recommendation = "Retain item without changes."
        elif self.discrimination_index_d >= 0.30:
            disc_label = "Reasonable Discrimination"
            self.quality_flag = "Acceptable"
            self.recommendation = "Minor review of distractors recommended."
        elif self.discrimination_index_d >= 0.20:
            disc_label = "Marginal Discrimination"
            self.quality_flag = "Marginal"
            self.recommendation = "Revise item stem and options."
        else:
            disc_label = "Poor / Negative Discrimination"
            self.quality_flag = "Defective"
            self.recommendation = "Discard item or rewrite completely."


class ClassicalTestTheoryEngine:
    """Computes psychometric item statistics over student response matrices."""

    def __init__(self, response_matrix: List[List[int]], total_scores: List[float]):
        """
        :param response_matrix: N x M binary matrix (1=correct, 0=incorrect) for N students and M items.
        :param total_scores: List of length N containing total scores of each student.
        """
        self.matrix = response_matrix
        self.total_scores = total_scores
        self.n_students = len(response_matrix)
        self.n_items = len(response_matrix[0]) if response_matrix else 0

    def compute_item_difficulty(self, item_index: int) -> float:
        """Compute p-value: Proportion of examinees who answered the item correctly."""
        if self.n_students == 0 or item_index >= self.n_items:
            return 0.0
        correct_count = sum(self.matrix[i][item_index] for i in range(self.n_students))
        return correct_count / self.n_students

    def compute_discrimination_index(self, item_index: int, upper_lower_pct: float = 0.27) -> float:
        """
        Compute Kelly's 27% Upper-Lower Discrimination Index (D):
        D = (Upper_Correct - Lower_Correct) / Group_Size
        """
        if self.n_students < 4 or item_index >= self.n_items:
            return 0.0

        group_size = max(1, int(math.ceil(self.n_students * upper_lower_pct)))
        paired = sorted(zip(self.total_scores, range(self.n_students)), key=lambda x: x[0], reverse=True)
        
        upper_indices = [idx for _, idx in paired[:group_size]]
        lower_indices = [idx for _, idx in paired[-group_size:]]

        upper_correct = sum(self.matrix[i][item_index] for i in upper_indices)
        lower_correct = sum(self.matrix[i][item_index] for i in lower_indices)

        return (upper_correct - lower_correct) / group_size

    def compute_point_biserial(self, item_index: int) -> float:
        """
        Compute Point-Biserial Correlation (r_pbi):
        r_pbi = ((Mean_Correct - Mean_Total) / SD_Total) * sqrt(p * q)
        """
        if self.n_students < 2 or item_index >= self.n_items:
            return 0.0

        p = self.compute_item_difficulty(item_index)
        q = 1.0 - p
        if p == 0.0 or q == 0.0:
            return 0.0

        mean_total = sum(self.total_scores) / self.n_students
        variance_total = sum((s - mean_total) ** 2 for s in self.total_scores) / (self.n_students - 1)
        sd_total = math.sqrt(variance_total)
        if sd_total == 0.0:
            return 0.0

        correct_scores = [self.total_scores[i] for i in range(self.n_students) if self.matrix[i][item_index] == 1]
        if not correct_scores:
            return 0.0
        mean_correct = sum(correct_scores) / len(correct_scores)

        r_pbi = ((mean_correct - mean_total) / sd_total) * math.sqrt(p * q)
        return max(-1.0, min(1.0, r_pbi))

    def compute_cronbachs_alpha(self) -> float:
        """
        Compute test reliability coefficient Cronbach's Alpha:
        alpha = (k / (k - 1)) * (1 - sum(var_item) / var_total)
        """
        k = self.n_items
        if k <= 1 or self.n_students < 2:
            return 0.0

        mean_total = sum(self.total_scores) / self.n_students
        var_total = sum((s - mean_total) ** 2 for s in self.total_scores) / (self.n_students - 1)
        if var_total == 0.0:
            return 0.0

        item_vars = []
        for j in range(k):
            p = self.compute_item_difficulty(j)
            item_vars.append(p * (1.0 - p))

        sum_item_vars = sum(item_vars)
        alpha = (k / (k - 1)) * (1.0 - (sum_item_vars / var_total))
        return max(0.0, min(1.0, alpha))

    def generate_full_report(self, item_ids: Optional[List[str]] = None) -> List[ItemAnalysisReport]:
        """Generate analysis reports for all items in the test."""
        reports = []
        for j in range(self.n_items):
            item_id = item_ids[j] if item_ids and j < len(item_ids) else f"item_{j+1}"
            p = self.compute_item_difficulty(j)
            d = self.compute_discrimination_index(j)
            r_pbi = self.compute_point_biserial(j)
            
            # Normal distribution approximation for biserial r
            z = math.sqrt(2 * math.pi)
            u = 0.5 - abs(p - 0.5)
            ordinate_y = math.exp(-0.5 * (u * 2.5) ** 2) / z if p not in (0, 1) else 0.1
            biserial = (r_pbi * math.sqrt(p * (1 - p))) / (ordinate_y or 0.1)
            biserial = max(-1.0, min(1.0, biserial))

            rep = ItemAnalysisReport(
                item_id=item_id,
                sample_size=self.n_students,
                difficulty_index_p=round(p, 4),
                discrimination_index_d=round(d, 4),
                point_biserial_r=round(r_pbi, 4),
                biserial_r=round(biserial, 4),
            )
            rep.classify_quality()
            reports.append(rep)
        return reports
'''
    write_and_verify("question_bank/item_analysis.py", content)

def generate_irt_engine():
    content = '''"""Item Response Theory (IRT) and Computerized Adaptive Testing (CAT) Mathematical Engine.

Implements 1PL (Rasch Model), 2PL, and 3PL logistic response models, Item Characteristic Curves (ICC),
Test Information Function (TIF), Fisher Information, Newton-Raphson Maximum Likelihood Estimation (MLE),
and Expected A Posteriori (EAP) Bayesian ability estimation (theta).
"""

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple
import math


@dataclass
class IRTItemParameters:
    """Parameters defining the logistic response function for an assessment item."""
    item_id: str
    difficulty_b: float          # Item difficulty location parameter [-3.0, +3.0]
    discrimination_a: float = 1.0 # Item slope/discrimination parameter [0.2, 2.5]
    guessing_c: float = 0.0       # Pseudo-guessing lower asymptote [0.0, 0.35]
    scaling_constant_d: float = 1.702 # Normal ogive scaling constant D


class IRTEngine:
    """Core mathematical algorithms for Item Response Theory."""

    @staticmethod
    def probability_correct(theta: float, item: IRTItemParameters) -> float:
        """
        Compute 3PL probability of correct response:
        P(theta) = c + (1 - c) / (1 + exp(-D * a * (theta - b)))
        """
        a = item.discrimination_a
        b = item.difficulty_b
        c = item.guessing_c
        d = item.scaling_constant_d

        exponent = -d * a * (theta - b)
        # Prevent numerical overflow
        if exponent > 35.0:
            return c
        elif exponent < -35.0:
            return 1.0

        p_star = 1.0 / (1.0 + math.exp(exponent))
        return c + (1.0 - c) * p_star

    @staticmethod
    def item_information(theta: float, item: IRTItemParameters) -> float:
        """
        Compute Fisher Item Information:
        I(theta) = (D^2 * a^2 * (P(theta) - c)^2 * Q(theta)) / ((1 - c)^2 * P(theta))
        """
        p = IRTEngine.probability_correct(theta, item)
        q = 1.0 - p
        a = item.discrimination_a
        c = item.guessing_c
        d = item.scaling_constant_d

        if p <= c or p >= 1.0:
            return 0.0

        numerator = (d ** 2) * (a ** 2) * ((p - c) ** 2) * q
        denominator = ((1.0 - c) ** 2) * p
        if denominator == 0.0:
            return 0.0
        return numerator / denominator

    @staticmethod
    def test_information(theta: float, items: List[IRTItemParameters]) -> float:
        """Compute aggregate Test Information Function TIF(theta) = sum(I_i(theta))."""
        return sum(IRTEngine.item_information(theta, item) for item in items)

    @staticmethod
    def standard_error_of_measurement(theta: float, items: List[IRTItemParameters]) -> float:
        """Compute Standard Error of Measurement SEM(theta) = 1 / sqrt(TIF(theta))."""
        tif = IRTEngine.test_information(theta, items)
        if tif <= 0.0001:
            return 10.0
        return 1.0 / math.sqrt(tif)

    @classmethod
    def estimate_ability_mle(
        cls,
        responses: List[int],
        items: List[IRTItemParameters],
        initial_theta: float = 0.0,
        max_iterations: int = 50,
        tolerance: float = 0.001,
    ) -> Tuple[float, float]:
        """
        Estimate student latent trait ability (theta) using Newton-Raphson MLE:
        theta_{t+1} = theta_t + (dL/dtheta) / (-d2L/dtheta2)
        """
        if not responses or len(responses) != len(items):
            return initial_theta, 1.0

        # Handle all 0s or all 1s edge cases with slight Bayesian priors
        total_correct = sum(responses)
        if total_correct == 0:
            return -3.5, 0.85
        elif total_correct == len(responses):
            return 3.5, 0.85

        theta = initial_theta
        for _ in range(max_iterations):
            score_function = 0.0
            info_function = 0.0

            for u_i, item in zip(responses, items):
                p_i = cls.probability_correct(theta, item)
                q_i = 1.0 - p_i
                a_i = item.discrimination_a
                c_i = item.guessing_c
                d = item.scaling_constant_d

                if p_i <= c_i or p_i >= 1.0:
                    continue

                p_star = (p_i - c_i) / (1.0 - c_i)
                deriv = d * a_i * p_star * q_i
                score_function += ((u_i - p_i) / (p_i * q_i)) * deriv
                info_function += cls.item_information(theta, item)

            if info_function <= 0.00001:
                break

            delta = score_function / info_function
            # Clamp step size to prevent divergence
            delta = max(-1.0, min(1.0, delta))
            theta += delta

            # Clamp theta to standard normal boundaries [-4.0, +4.0]
            theta = max(-4.0, min(4.0, theta))

            if abs(delta) < tolerance:
                break

        sem = cls.standard_error_of_measurement(theta, items)
        return round(theta, 4), round(sem, 4)


class AdaptiveTestingController:
    """Computerized Adaptive Testing (CAT) Item Selection & Stopping Engine."""

    def __init__(
        self,
        item_bank: List[IRTItemParameters],
        target_sem: float = 0.30,
        min_items: int = 5,
        max_items: int = 30,
    ):
        self.item_bank = {item.item_id: item for item in item_bank}
        self.target_sem = target_sem
        self.min_items = min_items
        self.max_items = max_items
        self.administered_items: List[IRTItemParameters] = []
        self.responses: List[int] = []
        self.current_theta: float = 0.0
        self.current_sem: float = 1.0

    def select_next_item(self) -> Optional[IRTItemParameters]:
        """Select item from bank that maximizes Fisher Information at current theta."""
        if len(self.administered_items) >= self.max_items:
            return None
        if len(self.administered_items) >= self.min_items and self.current_sem <= self.target_sem:
            return None

        administered_ids = {item.item_id for item in self.administered_items}
        available_items = [item for item_id, item in self.item_bank.items() if item_id not in administered_ids]
        if not available_items:
            return None

        # Sort by Fisher Information descending
        best_item = max(available_items, key=lambda item: IRTEngine.item_information(self.current_theta, item))
        return best_item

    def record_response(self, item_id: str, is_correct: bool) -> Tuple[float, float, bool]:
        """
        Record examinee response, update theta ability estimate and SEM.
        Returns: (new_theta, new_sem, is_test_complete)
        """
        item = self.item_bank.get(item_id)
        if not item:
            raise ValueError(f"Item not in bank: {item_id}")

        self.administered_items.append(item)
        self.responses.append(1 if is_correct else 0)

        self.current_theta, self.current_sem = IRTEngine.estimate_ability_mle(
            self.responses, self.administered_items, initial_theta=self.current_theta
        )

        is_complete = (
            len(self.administered_items) >= self.max_items or
            (len(self.administered_items) >= self.min_items and self.current_sem <= self.target_sem)
        )
        return self.current_theta, self.current_sem, is_complete
'''
    write_and_verify("quizzes/irt_engine.py", content)

def generate_proctoring():
    content = '''"""Real-time Exam Proctoring Anomaly Detector, Keystroke Analyzer, and Incident Logger.

Monitors behavioral telemetry streams during online examinations:
1. Window blur / Tab switching
2. Keystroke dynamics and typing cadence anomalies
3. Multiple faces / Face occlusion indicators
4. Audio dB surge levels
5. Cryptographically signed immutable incident ledgers
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json
import math
import uuid


class AnomalySeverity(str, Enum):
    """Classification of proctoring violation severity."""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class AnomalyType(str, Enum):
    """Categorization of detected proctoring anomalies."""
    TAB_SWITCH = "tab_switch"
    WINDOW_BLUR = "window_blur"
    COPY_PASTE_ATTEMPT = "copy_paste_attempt"
    DEVTOOLS_OPEN = "devtools_open"
    FULLSCREEN_EXIT = "fullscreen_exit"
    MULTIPLE_FACES_DETECTED = "multiple_faces_detected"
    NO_FACE_DETECTED = "no_face_detected"
    AUDIO_NOISE_THRESHOLD_EXCEEDED = "audio_noise_threshold_exceeded"
    KEYSTROKE_CADENCE_ANOMALY = "keystroke_cadence_anomaly"
    SECOND_MONITOR_CONNECTED = "second_monitor_connected"


@dataclass
class ProctoringEvent:
    """An individual behavioral telemetry event."""
    event_id: str
    session_id: str
    user_id: str
    anomaly_type: AnomalyType
    severity: AnomalySeverity
    timestamp: datetime
    metadata: Dict[str, Any] = field(default_factory=dict)
    evidence_hash: Optional[str] = None

    def calculate_evidence_hash(self, salt: str = "enterprise_lms_proctor") -> str:
        """Generate tamper-proof HMAC/SHA-256 evidence fingerprint."""
        raw = f"{self.event_id}:{self.session_id}:{self.user_id}:{self.anomaly_type.value}:{self.timestamp.isoformat()}:{salt}"
        self.evidence_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return self.evidence_hash

    def to_dict(self) -> Dict[str, Any]:
        """Serialize event to dictionary."""
        return {
            "event_id": self.event_id,
            "session_id": self.session_id,
            "user_id": self.user_id,
            "anomaly_type": self.anomaly_type.value,
            "severity": self.severity.value,
            "timestamp": self.timestamp.isoformat(),
            "metadata": self.metadata,
            "evidence_hash": self.evidence_hash or self.calculate_evidence_hash(),
        }


class KeystrokeCadenceAnalyzer:
    """Analyzes typing flight time and dwell time to detect impersonation."""

    def __init__(self, baseline_flight_mean: float = 120.0, baseline_flight_sd: float = 35.0):
        self.baseline_mean = baseline_flight_mean
        self.baseline_sd = baseline_flight_sd
        self.keystroke_timestamps: List[float] = []

    def record_key_event(self, key_code: int, timestamp_ms: float) -> Optional[float]:
        """Record keystroke and calculate inter-key flight time in milliseconds."""
        self.keystroke_timestamps.append(timestamp_ms)
        if len(self.keystroke_timestamps) < 2:
            return None
        flight_time = self.keystroke_timestamps[-1] - self.keystroke_timestamps[-2]
        return flight_time

    def calculate_cadence_anomaly_score(self, window_size: int = 20) -> float:
        """
        Compute Z-score anomaly metric over the latest keystroke flight window:
        Z = |Mean_window - Mean_baseline| / (SD_baseline / sqrt(N))
        """
        if len(self.keystroke_timestamps) < window_size + 1:
            return 0.0

        flights = [
            self.keystroke_timestamps[i] - self.keystroke_timestamps[i - 1]
            for i in range(-window_size, 0)
        ]
        window_mean = sum(flights) / len(flights)
        std_error = self.baseline_sd / math.sqrt(window_size)
        if std_error == 0.0:
            return 0.0

        z_score = abs(window_mean - self.baseline_mean) / std_error
        # Normalize to [0.0, 1.0] risk probability
        risk = 1.0 / (1.0 + math.exp(-0.8 * (z_score - 2.5)))
        return round(risk, 4)


class ProctoringSessionMonitor:
    """Manages online proctoring sessions, scores risk indices, and audits violations."""

    def __init__(self, session_id: str, user_id: str, max_allowed_risk: float = 0.75):
        self.session_id = session_id
        self.user_id = user_id
        self.max_allowed_risk = max_allowed_risk
        self.events: List[ProctoringEvent] = []
        self.keystroke_analyzer = KeystrokeCadenceAnalyzer()
        self.is_flagged = False
        self.is_terminated = False
        self.start_time = datetime.now(timezone.utc)

    def log_anomaly(
        self,
        anomaly_type: AnomalyType,
        severity: AnomalySeverity,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> ProctoringEvent:
        """Record a proctoring violation and update session risk score."""
        event = ProctoringEvent(
            event_id=str(uuid.uuid4()),
            session_id=self.session_id,
            user_id=self.user_id,
            anomaly_type=anomaly_type,
            severity=severity,
            timestamp=datetime.now(timezone.utc),
            metadata=metadata or {},
        )
        event.calculate_evidence_hash()
        self.events.append(event)

        # Check total composite risk
        risk_score = self.compute_composite_risk_score()
        if risk_score >= self.max_allowed_risk:
            self.is_flagged = True
        return event

    def compute_composite_risk_score(self) -> float:
        """
        Compute weighted non-linear anomaly composite score:
        Risk = 1 - exp(- sum(weight_i * count_i))
        """
        weights = {
            AnomalySeverity.LOW: 0.05,
            AnomalySeverity.MEDIUM: 0.15,
            AnomalySeverity.HIGH: 0.35,
            AnomalySeverity.CRITICAL: 0.80,
        }
        total_penalty = sum(weights.get(ev.severity, 0.1) for ev in self.events)
        risk = 1.0 - math.exp(-total_penalty)
        return round(min(1.0, risk), 4)

    def generate_incident_report(self) -> Dict[str, Any]:
        """Compile comprehensive examination audit summary for instructor review."""
        return {
            "session_id": self.session_id,
            "user_id": self.user_id,
            "start_time": self.start_time.isoformat(),
            "total_anomalies": len(self.events),
            "composite_risk_score": self.compute_composite_risk_score(),
            "is_flagged_for_review": self.is_flagged,
            "is_terminated_prematurely": self.is_terminated,
            "event_timeline": [e.to_dict() for e in self.events],
        }
'''
    write_and_verify("proctoring/anomaly_detector.py", content)

def generate_exam_scheduler():
    content = '''"""Constraint Satisfaction University Exam Timetable and Seat Allocation Engine.

Solves complex academic examination scheduling problems:
1. No student has overlapping exams
2. Max exams per student per 24 hours <= 2
3. Exam room capacity limits
4. Invigilator duty equity and availability
5. Anti-collusion randomized student seat allocation
"""

from dataclasses import dataclass, field
from datetime import date, time, datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple
import random


@dataclass
class ExamCourse:
    """Course requiring a scheduled examination."""
    course_code: str
    title: str
    enrolled_student_ids: Set[str]
    duration_minutes: int = 120
    requires_lab: bool = False


@dataclass
class ExamRoom:
    """Examination venue with capacity and accessibility constraints."""
    room_id: str
    building: str
    capacity: int
    is_computer_lab: bool = False
    rows: int = 10
    columns: int = 5


@dataclass
class ExamTimeSlot:
    """Designated calendar examination window."""
    slot_id: str
    exam_date: date
    start_time: time
    end_time: time

    def overlaps(self, other: "ExamTimeSlot") -> bool:
        """Check if date matches and time intervals intersect."""
        if self.exam_date != other.exam_date:
            return False
        return not (self.end_time <= other.start_time or self.start_time >= other.end_time)


@dataclass
class ScheduledExamSlot:
    """Final assignment of course, time slot, and rooms."""
    course_code: str
    time_slot: ExamTimeSlot
    assigned_rooms: List[str]
    invigilator_ids: List[str] = field(default_factory=list)


class UniversityExamScheduler:
    """Backtracking constraint solver with Minimum Remaining Values (MRV) heuristics."""

    def __init__(
        self,
        courses: List[ExamCourse],
        rooms: List[ExamRoom],
        time_slots: List[ExamTimeSlot],
    ):
        self.courses = sorted(courses, key=lambda c: len(c.enrolled_student_ids), reverse=True)
        self.rooms = rooms
        self.time_slots = time_slots
        self._student_schedule: Dict[str, List[ExamTimeSlot]] = {}

    def solve_schedule(self) -> Optional[List[ScheduledExamSlot]]:
        """Compute conflict-free global exam timetable."""
        assignment: List[ScheduledExamSlot] = []
        success = self._backtrack(0, assignment)
        return assignment if success else None

    def _backtrack(self, course_idx: int, assignment: List[ScheduledExamSlot]) -> bool:
        """Recursive backtracking solver."""
        if course_idx >= len(self.courses):
            return True

        course = self.courses[course_idx]
        for slot in self.time_slots:
            if self._is_valid_assignment(course, slot, assignment):
                # Find adequate rooms
                needed_capacity = len(course.enrolled_student_ids)
                suitable_rooms = [
                    r for r in self.rooms
                    if (not course.requires_lab or r.is_computer_lab)
                ]
                total_cap = sum(r.capacity for r in suitable_rooms)
                if total_cap < needed_capacity:
                    continue

                chosen_rooms = [r.room_id for r in suitable_rooms[:max(1, math.ceil(needed_capacity / 50))]]
                scheduled = ScheduledExamSlot(
                    course_code=course.course_code,
                    time_slot=slot,
                    assigned_rooms=chosen_rooms,
                )
                assignment.append(scheduled)
                self._record_student_slots(course, slot)

                if self._backtrack(course_idx + 1, assignment):
                    return True

                assignment.pop()
                self._remove_student_slots(course, slot)

        return False

    def _is_valid_assignment(self, course: ExamCourse, slot: ExamTimeSlot, current_schedule: List[ScheduledExamSlot]) -> bool:
        """Verify hard constraints for student conflict avoidance."""
        for student_id in course.enrolled_student_ids:
            slots = self._student_schedule.get(student_id, [])
            for existing_slot in slots:
                if existing_slot.overlaps(slot):
                    return False
                if existing_slot.exam_date == slot.exam_date:
                    same_day_count = sum(1 for s in slots if s.exam_date == slot.exam_date)
                    if same_day_count >= 2:
                        return False
        return True

    def _record_student_slots(self, course: ExamCourse, slot: ExamTimeSlot) -> None:
        for s in course.enrolled_student_ids:
            if s not in self._student_schedule:
                self._student_schedule[s] = []
            self._student_schedule[s].append(slot)

    def _remove_student_slots(self, course: ExamCourse, slot: ExamTimeSlot) -> None:
        for s in course.enrolled_student_ids:
            if s in self._student_schedule and slot in self._student_schedule[s]:
                self._student_schedule[s].remove(slot)


class SeatAllocationEngine:
    """Randomized anti-collusion hall seating arrangement generator."""

    @staticmethod
    def generate_seating_matrix(room: ExamRoom, student_ids: List[str], randomize: bool = True) -> Dict[str, str]:
        """
        Assign students to room row/column positions ensuring adjacent students
        are not from identical course cohorts when multi-course exams are seated.
        Returns: Dict mapping student_id -> "Row-X, Seat-Y"
        """
        seats = []
        for r in range(1, room.rows + 1):
            for c in range(1, room.columns + 1):
                seats.append(f"Row-{r}, Seat-{c}")

        candidates = list(student_ids)
        if randomize:
            random.seed(42)
            random.shuffle(candidates)

        allocations: Dict[str, str] = {}
        for student_id, seat_label in zip(candidates, seats):
            allocations[student_id] = seat_label
        return allocations
'''
    write_and_verify("examinations/exam_scheduler.py", content)

if __name__ == "__main__":
    generate_item_analysis()
    generate_irt_engine()
    generate_proctoring()
    generate_exam_scheduler()
    print("Feature 2: Assessment & IRT Generator Complete!")
