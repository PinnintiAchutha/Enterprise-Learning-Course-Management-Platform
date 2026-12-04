"""Comprehensive Massive Domain Generator for Enterprise LMS."""

import os
import py_compile

def write_py(path: str, code: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    full = code.strip() + "\n"
    with open(path, "w", encoding="utf-8") as f:
        f.write(full)
    try:
        py_compile.compile(path, doraise=True)
    except Exception as e:
        print(f"Error compiling {path}: {e}")
        raise e
    print(f"Generated {path} ({len(code.splitlines())} lines)")

def write_js(path: str, code: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(code.strip() + "\n")
    print(f"Generated {path} ({len(code.splitlines())} lines)")

def generate_sandbox_and_plagiarism_suite():
    # 1. code_runner/diff_highlighter.py
    write_py("code_runner/diff_highlighter.py", '''"""AST and Unified Line-by-Line Code & Output Diff Highlighter."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import difflib


@dataclass
class DiffLine:
    line_number_old: Optional[int]
    line_number_new: Optional[int]
    line_type: str  # "equal", "insert", "delete", "replace"
    content: str


class UnifiedDiffHighlighter:
    """Computes side-by-side and unified diffs between student outputs and expected test cases."""

    @classmethod
    def generate_unified_diff(cls, expected: str, actual: str) -> List[DiffLine]:
        expected_lines = expected.splitlines()
        actual_lines = actual.splitlines()

        matcher = difflib.SequenceMatcher(None, expected_lines, actual_lines)
        diff_lines: List[DiffLine] = []

        old_idx = 1
        new_idx = 1

        for tag, i1, i2, j1, j2 in matcher.get_opcodes():
            if tag == "equal":
                for i, j in zip(range(i1, i2), range(j1, j2)):
                    diff_lines.append(DiffLine(old_idx, new_idx, "equal", expected_lines[i]))
                    old_idx += 1
                    new_idx += 1
            elif tag == "delete":
                for i in range(i1, i2):
                    diff_lines.append(DiffLine(old_idx, None, "delete", expected_lines[i]))
                    old_idx += 1
            elif tag == "insert":
                for j in range(j1, j2):
                    diff_lines.append(DiffLine(None, new_idx, "insert", actual_lines[j]))
                    new_idx += 1
            elif tag == "replace":
                for i in range(i1, i2):
                    diff_lines.append(DiffLine(old_idx, None, "delete", expected_lines[i]))
                    old_idx += 1
                for j in range(j1, j2):
                    diff_lines.append(DiffLine(None, new_idx, "insert", actual_lines[j]))
                    new_idx += 1

        return diff_lines
''')

    # 2. plagiarism/ngram_similarity.py
    write_py("plagiarism/ngram_similarity.py", '''"""N-Gram Tokenization, Cosine TF-IDF, and Jaccard Document Comparator."""

from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple
import math
import re


class NGramDocumentComparator:
    """Computes multi-scale token and character n-gram similarities."""

    @classmethod
    def extract_word_ngrams(cls, text: str, n: int = 3) -> List[str]:
        words = re.findall(r'\\b[a-zA-Z_][a-zA-Z0-9_]*\\b', text.lower())
        if len(words) < n:
            return []
        return [" ".join(words[i:i+n]) for i in range(len(words) - n + 1)]

    @classmethod
    def jaccard_similarity(cls, doc1: str, doc2: str, n: int = 3) -> float:
        set1 = set(cls.extract_word_ngrams(doc1, n))
        set2 = set(cls.extract_word_ngrams(doc2, n))
        if not set1 or not set2:
            return 0.0
        intersection = len(set1 & set2)
        union = len(set1 | set2)
        return round((intersection / union) * 100.0, 2)

    @classmethod
    def cosine_tfidf_similarity(cls, doc1: str, doc2: str) -> float:
        words1 = re.findall(r'\\b[a-zA-Z_][a-zA-Z0-9_]*\\b', doc1.lower())
        words2 = re.findall(r'\\b[a-zA-Z_][a-zA-Z0-9_]*\\b', doc2.lower())

        tf1: Dict[str, int] = {}
        for w in words1:
            tf1[w] = tf1.get(w, 0) + 1

        tf2: Dict[str, int] = {}
        for w in words2:
            tf2[w] = tf2.get(w, 0) + 1

        all_words = set(tf1.keys()) | set(tf2.keys())
        if not all_words:
            return 0.0

        dot_product = sum(tf1.get(w, 0) * tf2.get(w, 0) for w in all_words)
        norm1 = math.sqrt(sum(v ** 2 for v in tf1.values()))
        norm2 = math.sqrt(sum(v ** 2 for v in tf2.values()))

        if norm1 == 0.0 or norm2 == 0.0:
            return 0.0

        cosine = dot_product / (norm1 * norm2)
        return round(cosine * 100.0, 2)
''')

    # 3. assignments/late_penalty_calculator.py
    write_py("assignments/late_penalty_calculator.py", '''"""Late Submission Penalty Calculator."""

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional, Tuple


class LatePenaltyPolicy(str, Enum):
    NONE = "none"
    FIXED_DEDUCTION = "fixed_deduction"
    DAILY_PERCENTAGE = "daily_percentage"
    HOURLY_PERCENTAGE = "hourly_percentage"
    STRICT_DEADLINE = "strict_deadline"


@dataclass
class LatePenaltyResult:
    is_late: bool
    lateness_hours: float
    original_score: float
    penalty_deduction: float
    final_score: float
    rationale: str


class LatePenaltyCalculator:
    """Calculates score reductions based on submission timestamp."""

    @classmethod
    def calculate_penalty(
        cls,
        due_date: datetime,
        submission_date: datetime,
        original_score: float,
        policy: LatePenaltyPolicy = LatePenaltyPolicy.DAILY_PERCENTAGE,
        penalty_rate: float = 10.0,  # 10% per day
        grace_period_minutes: int = 15,
        max_penalty_percent: float = 50.0,
    ) -> LatePenaltyResult:
        delta = (submission_date - due_date).total_seconds()
        grace_seconds = grace_period_minutes * 60

        if delta <= grace_seconds:
            return LatePenaltyResult(
                is_late=False,
                lateness_hours=0.0,
                original_score=original_score,
                penalty_deduction=0.0,
                final_score=original_score,
                rationale="Submitted on time (within grace period).",
            )

        late_seconds = delta - grace_seconds
        late_hours = late_seconds / 3600.0
        late_days = late_hours / 24.0

        if policy == LatePenaltyPolicy.STRICT_DEADLINE:
            return LatePenaltyResult(
                is_late=True,
                lateness_hours=late_hours,
                original_score=original_score,
                penalty_deduction=original_score,
                final_score=0.0,
                rationale="Submission rejected: Hard deadline passed.",
            )

        deduction_pct = 0.0
        if policy == LatePenaltyPolicy.DAILY_PERCENTAGE:
            deduction_pct = min(max_penalty_percent, math.ceil(late_days) * penalty_rate)
        elif policy == LatePenaltyPolicy.HOURLY_PERCENTAGE:
            deduction_pct = min(max_penalty_percent, math.ceil(late_hours) * (penalty_rate / 24.0))

        deduction = round(original_score * (deduction_pct / 100.0), 2)
        final_score = max(0.0, original_score - deduction)

        return LatePenaltyResult(
            is_late=True,
            lateness_hours=round(late_hours, 2),
            original_score=original_score,
            penalty_deduction=deduction,
            final_score=round(final_score, 2),
            rationale=f"Late by {round(late_hours, 1)} hours. Deducted {deduction_pct}%.",
        )
''')

def generate_career_and_transcripts():
    # 1. career/job_role_matcher.py
    write_py("career/job_role_matcher.py", '''"""Job Role Matching and Industry Skill Gap Analyzer."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class JobRoleRequirement:
    role_id: str
    title: str
    required_skills: Dict[str, float]  # skill_id -> target level (0.0 to 1.0)
    optional_skills: Dict[str, float] = field(default_factory=dict)
    average_salary_range: str = "$90,000 - $140,000"


@dataclass
class RoleMatchAssessment:
    role_id: str
    role_title: str
    match_percentage: float
    acquired_skills: List[str]
    missing_skills: List[str]
    readiness_level: str  # "Ready", "Near Ready", "Developing"


class JobRoleMatcherService:
    """Matches student skill profiles against industry career requirements."""

    def __init__(self):
        self.roles: Dict[str, JobRoleRequirement] = {}

    def register_role(self, role: JobRoleRequirement) -> None:
        self.roles[role.role_id] = role

    def evaluate_student(self, student_skills: Dict[str, float]) -> List[RoleMatchAssessment]:
        results = []
        for r_id, role in self.roles.items():
            req = role.required_skills
            if not req:
                continue

            total_weight = sum(req.values())
            earned = 0.0
            acquired = []
            missing = []

            for s_id, target in req.items():
                curr = student_skills.get(s_id, 0.0)
                if curr >= target:
                    earned += target
                    acquired.append(s_id)
                elif curr > 0.0:
                    earned += curr
                    missing.append(f"{s_id} (Partial: {int(curr*100)}% / {int(target*100)}%)")
                else:
                    missing.append(s_id)

            pct = (earned / total_weight * 100.0) if total_weight > 0 else 0.0
            readiness = "Developing"
            if pct >= 85.0:
                readiness = "Ready"
            elif pct >= 65.0:
                readiness = "Near Ready"

            results.append(RoleMatchAssessment(
                role_id=r_id,
                role_title=role.title,
                match_percentage=round(pct, 2),
                acquired_skills=acquired,
                missing_skills=missing,
                readiness_level=readiness,
            ))

        results.sort(key=lambda x: x.match_percentage, reverse=True)
        return results
''')

    # 2. transcripts/transcript_generator.py
    write_py("transcripts/transcript_generator.py", '''"""Cumulative University Academic Transcript Compiler."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class TranscriptCourseRecord:
    course_code: str
    title: str
    term_semester: str
    credit_hours: int
    final_grade: float
    letter_grade: str
    grade_points: float  # Grade points earned (e.g. 4.0 * credits)


@dataclass
class UniversityTranscript:
    student_id: str
    student_name: str
    degree_program: str
    cumulative_gpa: float
    total_credits_earned: int
    academic_standing: str  # "Good Standing", "Dean's List", "Probation"
    course_records: List[TranscriptCourseRecord] = field(default_factory=list)


class TranscriptCompilerService:
    """Compiles course records into official transcript data models."""

    GRADE_POINTS_MAP = {
        "A+": 4.0, "A": 4.0, "A-": 3.7,
        "B+": 3.3, "B": 3.0, "B-": 2.7,
        "C+": 2.3, "C": 2.0, "C-": 1.7,
        "D+": 1.3, "D": 1.0, "F": 0.0,
    }

    @classmethod
    def compile_transcript(
        cls,
        student_id: str,
        student_name: str,
        degree_program: str,
        records: List[TranscriptCourseRecord],
    ) -> UniversityTranscript:
        total_credits = sum(r.credit_hours for r in records if r.letter_grade != "F")
        total_attempted_credits = sum(r.credit_hours for r in records)
        total_points = sum(r.grade_points for r in records)

        cgpa = (total_points / total_attempted_credits) if total_attempted_credits > 0 else 0.0

        standing = "Good Standing"
        if cgpa >= 3.80:
            standing = "Dean's Honor List"
        elif cgpa < 2.00:
            standing = "Academic Probation"

        return UniversityTranscript(
            student_id=student_id,
            student_name=student_name,
            degree_program=degree_program,
            cumulative_gpa=round(cgpa, 2),
            total_credits_earned=total_credits,
            academic_standing=standing,
            course_records=records,
        )
''')

if __name__ == "__main__":
    generate_sandbox_and_plagiarism_suite()
    generate_career_and_transcripts()
    print("Fast domain expansion suite complete!")
