"""Aiken & GIFT Assessment Format Batch Import Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import re


@dataclass
class ParsedBatchQuestion:
    """Imported assessment question."""
    prompt: str
    choices: List[str]
    correct_answer_index: int
    question_type: str = "multiple_choice"
    category: Optional[str] = None


class AikenGIFTParser:
    """Parses plain text Aiken and GIFT format question collections."""

    @classmethod
    def parse_aiken_format(cls, text: str) -> List[ParsedBatchQuestion]:
        """Parse Aiken format text stream into structured questions."""
        questions: List[ParsedBatchQuestion] = []
        lines = [l.strip() for l in text.splitlines() if l.strip()]

        current_prompt = ""
        current_choices: List[str] = []

        for line in lines:
            # Check answer line: ANSWER: A
            match_ans = re.match(r"^ANSWER:\s*([A-Z])", line, re.IGNORECASE)
            if match_ans:
                ans_letter = match_ans.group(1).upper()
                correct_idx = ord(ans_letter) - ord("A")
                if current_prompt and current_choices and 0 <= correct_idx < len(current_choices):
                    questions.append(ParsedBatchQuestion(
                        prompt=current_prompt,
                        choices=list(current_choices),
                        correct_answer_index=correct_idx
                    ))
                current_prompt = ""
                current_choices = []
                continue

            # Check choice line: A) text or A. text
            match_opt = re.match(r"^([A-Z])[\)\.]\s*(.+)$", line)
            if match_opt:
                current_choices.append(match_opt.group(2).strip())
            else:
                if not current_choices:
                    current_prompt = f"{current_prompt} {line}".strip() if current_prompt else line

        return questions
