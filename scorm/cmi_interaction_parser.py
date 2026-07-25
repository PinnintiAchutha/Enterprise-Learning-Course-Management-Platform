"""SCORM CMI Interaction Serialization, Pattern Parsing, and Scoring Engine.

Parses SCORM 1.2 and SCORM 2004 interaction patterns including choice (URN lists),
fill-in strings, matching pairs (source[.]target), numeric ranges (min[:]max),
sequencing orders, and performance steps.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple, Union
import re


class SCORMInteractionType(str, Enum):
    TRUE_FALSE = "true-false"
    CHOICE = "choice"
    FILL_IN = "fill-in"
    LONG_FILL_IN = "long-fill-in"
    LIKERT = "likert"
    MATCHING = "matching"
    PERFORMANCE = "performance"
    SEQUENCING = "sequencing"
    NUMERIC = "numeric"
    OTHER = "other"


@dataclass
class MatchingPair:
    source: str
    target: str

    def to_string(self) -> str:
        return f"{self.source}[.]{self.target}"

    @classmethod
    def from_string(cls, raw: str) -> Optional["MatchingPair"]:
        parts = raw.split("[.]")
        if len(parts) == 2:
            return cls(source=parts[0].strip(), target=parts[1].strip())
        parts_dot = raw.split(".")
        if len(parts_dot) == 2:
            return cls(source=parts_dot[0].strip(), target=parts_dot[1].strip())
        return None


@dataclass
class NumericRange:
    min_value: float
    max_value: float

    def contains(self, val: float) -> bool:
        return self.min_value <= val <= self.max_value

    @classmethod
    def from_string(cls, raw: str) -> Optional["NumericRange"]:
        if "[:]" in raw:
            parts = raw.split("[:]")
            try:
                return cls(min_value=float(parts[0]), max_value=float(parts[1]))
            except (ValueError, IndexError):
                return None
        try:
            v = float(raw)
            return cls(min_value=v, max_value=v)
        except ValueError:
            return None


class SCORMInteractionParser:
    """Parses and grades SCORM interaction responses against correct response patterns."""

    @classmethod
    def parse_learner_response(cls, itype: SCORMInteractionType, raw_response: str) -> Any:
        """Parse raw CMI response string into structured domain object."""
        if not raw_response:
            return None

        if itype == SCORMInteractionType.TRUE_FALSE:
            val = raw_response.strip().lower()
            return val in ("true", "t", "1")

        elif itype == SCORMInteractionType.CHOICE:
            # Comma or bracket separated choices
            clean = raw_response.strip().strip("[]")
            parts = [p.strip() for p in clean.split(",") if p.strip()]
            return parts

        elif itype in (SCORMInteractionType.FILL_IN, SCORMInteractionType.LONG_FILL_IN):
            return raw_response.strip()

        elif itype == SCORMInteractionType.MATCHING:
            pairs = []
            tokens = raw_response.split("[,]") if "[,]" in raw_response else raw_response.split(",")
            for tok in tokens:
                pair = MatchingPair.from_string(tok)
                if pair:
                    pairs.append(pair)
            return pairs

        elif itype == SCORMInteractionType.NUMERIC:
            return NumericRange.from_string(raw_response)

        elif itype == SCORMInteractionType.SEQUENCING:
            clean = raw_response.strip().strip("[]")
            return [p.strip() for p in clean.split(",") if p.strip()]

        return raw_response

    @classmethod
    def evaluate_interaction(
        cls,
        itype: SCORMInteractionType,
        learner_response: str,
        correct_patterns: List[str],
        weighting: float = 1.0,
    ) -> Tuple[str, float]:
        """
        Grade learner interaction against correct response patterns.
        Returns: (result_string ["correct", "incorrect", "unanticipated", "neutral"], score)
        """
        if not correct_patterns:
            return "neutral", 0.0

        parsed_learner = cls.parse_learner_response(itype, learner_response)

        for pattern in correct_patterns:
            parsed_pattern = cls.parse_learner_response(itype, pattern)
            if cls._is_match(itype, parsed_learner, parsed_pattern):
                return "correct", weighting

        return "incorrect", 0.0

    @classmethod
    def _is_match(cls, itype: SCORMInteractionType, learner_val: Any, pattern_val: Any) -> bool:
        if learner_val is None or pattern_val is None:
            return False

        if itype == SCORMInteractionType.TRUE_FALSE:
            return learner_val == pattern_val

        elif itype == SCORMInteractionType.CHOICE:
            # Set equality for choices
            if isinstance(learner_val, list) and isinstance(pattern_val, list):
                return set(learner_val) == set(pattern_val)
            return str(learner_val).strip() == str(pattern_val).strip()

        elif itype in (SCORMInteractionType.FILL_IN, SCORMInteractionType.LONG_FILL_IN):
            return str(learner_val).strip().lower() == str(pattern_val).strip().lower()

        elif itype == SCORMInteractionType.MATCHING:
            if isinstance(learner_val, list) and isinstance(pattern_val, list):
                l_set = {(p.source, p.target) for p in learner_val}
                p_set = {(p.source, p.target) for p in pattern_val}
                return l_set == p_set
            return False

        elif itype == SCORMInteractionType.NUMERIC:
            if isinstance(learner_val, NumericRange) and isinstance(pattern_val, NumericRange):
                return pattern_val.contains(learner_val.min_value)
            return False

        elif itype == SCORMInteractionType.SEQUENCING:
            return learner_val == pattern_val

        return str(learner_val).strip() == str(pattern_val).strip()
