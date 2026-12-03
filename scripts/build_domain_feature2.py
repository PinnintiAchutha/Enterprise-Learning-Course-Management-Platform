"""Feature 2 Domain Generator: Advanced Assessment, Item Analysis, IRT & Proctoring."""

import os
import py_compile

def write_code(path, code):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(code.strip() + "\n")
    if path.endswith(".py"):
        py_compile.compile(path, doraise=True)
    print(f"Generated {path} ({len(code.splitlines())} lines)")

def build_feature_2_modules():
    # 1. question_bank/gift_format_parser.py
    write_code("question_bank/gift_format_parser.py", '''"""Moodle GIFT Format Question Parser and Serializer.

Parses Multiple Choice, True/False, Short Answer, Numerical, Matching, Essay, and Missing Word questions.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
import re


class GIFTQuestionType(str, Enum):
    MULTIPLE_CHOICE = "multiple_choice"
    TRUE_FALSE = "true_false"
    SHORT_ANSWER = "short_answer"
    NUMERICAL = "numerical"
    MATCHING = "matching"
    ESSAY = "essay"
    DESCRIPTION = "description"


@dataclass
class ParsedGIFTQuestion:
    title: str
    question_text: str
    question_type: GIFTQuestionType
    options: List[Dict[str, Any]] = field(default_factory=list)
    general_feedback: Optional[str] = None
    tags: List[str] = field(default_factory=list)


class GIFTFormatParser:
    """Parser for Moodle GIFT format question files."""

    @classmethod
    def parse_text(cls, gift_content: str) -> List[ParsedGIFTQuestion]:
        """Parse multiple questions separated by blank lines."""
        questions: List[ParsedGIFTQuestion] = []
        raw_blocks = re.split(r'\\n\\s*\\n', gift_content.strip())

        for block in raw_blocks:
            clean_block = block.strip()
            if not clean_block or clean_block.startswith("//"):
                continue
            parsed = cls.parse_single_question(clean_block)
            if parsed:
                questions.append(parsed)

        return questions

    @classmethod
    def parse_single_question(cls, text: str) -> Optional[ParsedGIFTQuestion]:
        """Parse an individual GIFT question block."""
        # 1. Extract title if present: ::Title::
        title = "Question"
        m_title = re.match(r'^::(.*?)::', text)
        body = text
        if m_title:
            title = m_title.group(1).strip()
            body = text[m_title.end():].strip()

        # 2. Extract question body and answer block: { ... }
        m_ans = re.search(r'\\{(.*?)\\}', body, flags=re.DOTALL)
        if not m_ans:
            # Essay / Description
            return ParsedGIFTQuestion(title=title, question_text=body, question_type=GIFTQuestionType.DESCRIPTION)

        stem = body[:m_ans.start()].strip() + " " + body[m_ans.end():].strip()
        ans_content = m_ans.group(1).strip()

        # Classify by answer syntax
        if not ans_content:
            return ParsedGIFTQuestion(title=title, question_text=stem.strip(), question_type=GIFTQuestionType.ESSAY)

        if ans_content.upper() in ("T", "TRUE", "F", "FALSE"):
            is_true = ans_content.upper() in ("T", "TRUE")
            return ParsedGIFTQuestion(
                title=title,
                question_text=stem.strip(),
                question_type=GIFTQuestionType.TRUE_FALSE,
                options=[{"text": "True", "is_correct": is_true}, {"text": "False", "is_correct": not is_true}],
            )

        if ans_content.startswith("#"):
            # Numerical question {#42:2}
            return ParsedGIFTQuestion(
                title=title,
                question_text=stem.strip(),
                question_type=GIFTQuestionType.NUMERICAL,
                options=[{"numerical_target": ans_content[1:].strip()}],
            )

        if "=" in ans_content and "->" in ans_content:
            # Matching question
            pairs = []
            for line in ans_content.splitlines():
                line = line.strip().lstrip("=")
                if "->" in line:
                    left, right = line.split("->", 1)
                    pairs.append({"source": left.strip(), "target": right.strip()})
            return ParsedGIFTQuestion(
                title=title,
                question_text=stem.strip(),
                question_type=GIFTQuestionType.MATCHING,
                options=pairs,
            )

        # Multiple choice or short answer
        options = []
        tokens = re.findall(r'([=~][^=~#]+(?:#[^=~]+)?)', ans_content)
        for tok in tokens:
            prefix = tok[0]
            rest = tok[1:]
            fb = None
            if "#" in rest:
                text_part, fb = rest.split("#", 1)
            else:
                text_part = rest
            options.append({
                "text": text_part.strip(),
                "is_correct": (prefix == "="),
                "feedback": fb.strip() if fb else None,
            })

        return ParsedGIFTQuestion(
            title=title,
            question_text=stem.strip(),
            question_type=GIFTQuestionType.MULTIPLE_CHOICE,
            options=options,
        )
''')

    # 2. question_bank/bloom_taxonomy.py
    write_code("question_bank/bloom_taxonomy.py", '''"""Bloom's Revised Taxonomy Cognitive Classification Engine."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class BloomTaxonomyLevel(int, Enum):
    REMEMBER = 1    # Knowledge retrieval (Define, List, Recall)
    UNDERSTAND = 2  # Comprehension (Explain, Summarize, Classify)
    APPLY = 3       # Execution (Calculate, Implement, Solve)
    ANALYZE = 4     # Differentiation (Compare, Deconstruct, Contrast)
    EVALUATE = 5    # Judgment (Critique, Defend, Assess)
    CREATE = 6      # Synthesis (Design, Construct, Formulate)


class BloomTaxonomyClassifier:
    """Classifies questions by cognitive depth using action verbs and NLP heuristics."""

    VERB_LEXICON: Dict[BloomTaxonomyLevel, Set[str]] = {
        BloomTaxonomyLevel.REMEMBER: {
            "define", "list", "name", "recall", "identify", "state", "match", "recognize", "label", "select"
        },
        BloomTaxonomyLevel.UNDERSTAND: {
            "explain", "summarize", "describe", "interpret", "classify", "compare", "paraphrase", "discuss", "illustrate"
        },
        BloomTaxonomyLevel.APPLY: {
            "calculate", "compute", "solve", "implement", "execute", "demonstrate", "modify", "operate", "use"
        },
        BloomTaxonomyLevel.ANALYZE: {
            "analyze", "contrast", "differentiate", "distinguish", "deconstruct", "investigate", "categorize", "examine"
        },
        BloomTaxonomyLevel.EVALUATE: {
            "evaluate", "critique", "judge", "assess", "defend", "justify", "appraise", "validate", "rate"
        },
        BloomTaxonomyLevel.CREATE: {
            "design", "create", "construct", "formulate", "develop", "devise", "author", "synthesize", "generate"
        },
    }

    @classmethod
    def classify_question_text(cls, question_text: str) -> BloomTaxonomyLevel:
        """Heuristic classification based on keyword matching."""
        words = set(re_word.lower() for re_word in question_text.split() if len(re_word) > 2)
        
        # Check from highest cognitive level to lowest
        for level in sorted(BloomTaxonomyLevel, key=lambda l: l.value, reverse=True):
            lexicon = cls.VERB_LEXICON[level]
            if words & lexicon:
                return level

        return BloomTaxonomyLevel.UNDERSTAND  # Default fallback level
''')

    # 3. quizzes/timer_guard.py
    write_code("quizzes/timer_guard.py", '''"""Monotonic Assessment Countdown and Heartbeat Verification Guard."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple
import time


@dataclass
class QuizAttemptTimer:
    """Server-side tamper-proof attempt timer."""
    attempt_id: str
    user_id: str
    duration_seconds: int
    started_at_monotonic: float = field(default_factory=time.monotonic)
    last_heartbeat_monotonic: float = field(default_factory=time.monotonic)
    grace_period_seconds: int = 60
    is_submitted: bool = False

    @property
    def elapsed_seconds(self) -> float:
        return time.monotonic() - self.started_at_monotonic

    @property
    def remaining_seconds(self) -> float:
        rem = self.duration_seconds - self.elapsed_seconds
        return max(0.0, rem)

    @property
    def is_expired(self) -> bool:
        return self.elapsed_seconds > (self.duration_seconds + self.grace_period_seconds)


class QuizTimerGuard:
    """Manages active exam countdowns and prevents late client submissions."""

    def __init__(self):
        self._active_timers: Dict[str, QuizAttemptTimer] = {}

    def start_timer(self, attempt_id: str, user_id: str, duration_seconds: int) -> QuizAttemptTimer:
        timer = QuizAttemptTimer(attempt_id=attempt_id, user_id=user_id, duration_seconds=duration_seconds)
        self._active_timers[attempt_id] = timer
        return timer

    def record_heartbeat(self, attempt_id: str) -> Tuple[bool, float]:
        """Update client heartbeat and return remaining seconds."""
        timer = self._active_timers.get(attempt_id)
        if not timer or timer.is_submitted:
            return False, 0.0
        timer.last_heartbeat_monotonic = time.monotonic()
        if timer.is_expired:
            return False, 0.0
        return True, timer.remaining_seconds

    def validate_submission_timing(self, attempt_id: str) -> Tuple[bool, str]:
        """Verify that submission arrived before strict expiration boundary."""
        timer = self._active_timers.get(attempt_id)
        if not timer:
            return True, "Unmonitored timer"
        if timer.is_expired:
            return False, f"Submission rejected: Time limit exceeded by {round(timer.elapsed_seconds - timer.duration_seconds)}s."
        timer.is_submitted = True
        return True, "Timing valid"
''')

if __name__ == "__main__":
    build_feature_2_modules()
    print("Feature 2 domain modules generated successfully!")
