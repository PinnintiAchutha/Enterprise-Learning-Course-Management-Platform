"""Discussion Forum Sentiment & Toxic Language Moderation Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Set
import re


@dataclass
class ModerationAnalysis:
    """Text sentiment and toxicity evaluation."""
    sentiment_score: float  # -1.0 (very negative) to +1.0 (very positive)
    is_toxic: bool
    flagged_terms: List[str]
    moderation_action: str  # ALLOW, WARN, AUTO_FLAG


class DiscussionSentimentModerator:
    """Pure-Python sentiment analyzer and forum moderation filter."""

    POSITIVE_WORDS: Set[str] = {
        "helpful", "great", "excellent", "thanks", "clear", "solved", "good",
        "appreciate", "insightful", "awesome", "collaborative", "interesting"
    }

    NEGATIVE_WORDS: Set[str] = {
        "confused", "stuck", "frustrating", "broken", "wrong", "fail", "hard",
        "unclear", "difficult", "error", "bug", "missing"
    }

    PROHIBITED_TERMS: Set[str] = {
        "cheating", "dump", "exam_leak", "solution_leak", "pirate", "hack_grade"
    }

    @classmethod
    def analyze_post(cls, content: str) -> ModerationAnalysis:
        """Evaluate text sentiment score and security flag triggers."""
        words = re.findall(r"[a-z_]+", content.lower())
        if not words:
            return ModerationAnalysis(0.0, False, [], "ALLOW")

        pos_count = sum(1 for w in words if w in cls.POSITIVE_WORDS)
        neg_count = sum(1 for w in words if w in cls.NEGATIVE_WORDS)
        flagged = [w for w in words if w in cls.PROHIBITED_TERMS]

        total = len(words)
        sentiment = (pos_count - neg_count) / float(max(1, pos_count + neg_count))

        is_toxic = len(flagged) > 0
        action = "AUTO_FLAG" if is_toxic else ("WARN" if sentiment < -0.6 else "ALLOW")

        return ModerationAnalysis(
            sentiment_score=round(sentiment, 2),
            is_toxic=is_toxic,
            flagged_terms=flagged,
            moderation_action=action
        )
