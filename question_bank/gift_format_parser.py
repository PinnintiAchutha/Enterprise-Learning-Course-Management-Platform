"""Moodle GIFT Format Question Parser and Serializer.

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
        raw_blocks = re.split(r'\n\s*\n', gift_content.strip())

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
        m_ans = re.search(r'\{(.*?)\}', body, flags=re.DOTALL)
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
