"""Spaced Repetition (SuperMemo SM-2) Flashcard Deck Engine."""

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class FlashcardItem:
    card_id: str
    front_text: str
    back_text: str
    repetition_number: int = 0
    easiness_factor: float = 2.5
    interval_days: int = 1
    next_review_date: date = field(default_factory=date.today)


class SpacedRepetitionSM2Engine:
    """Implements the SuperMemo SM-2 spaced repetition algorithm for microlearning."""

    @classmethod
    def calculate_next_review(cls, card: FlashcardItem, grade_rating: int) -> FlashcardItem:
        """
        Grade rating: 0 to 5.
        5 = perfect response, 3 = correct with difficulty, 0 = complete blackout.
        """
        grade = max(0, min(5, grade_rating))

        # EF' = EF + (0.1 - (5 - grade) * (0.08 + (5 - grade) * 0.02))
        new_ef = card.easiness_factor + (0.1 - (5 - grade) * (0.08 + (5 - grade) * 0.02))
        card.easiness_factor = max(1.3, round(new_ef, 4))

        if grade >= 3:
            if card.repetition_number == 0:
                card.interval_days = 1
            elif card.repetition_number == 1:
                card.interval_days = 6
            else:
                card.interval_days = int(round(card.interval_days * card.easiness_factor))
            card.repetition_number += 1
        else:
            card.repetition_number = 0
            card.interval_days = 1

        card.next_review_date = date.today() + timedelta(days=card.interval_days)
        return card
