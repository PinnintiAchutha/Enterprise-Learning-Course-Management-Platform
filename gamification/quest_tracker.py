"""Gamification Daily Quests, Streaks, and Level Progression Engine."""

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class QuestCategory(str, Enum):
    LESSON_STREAK = "lesson_streak"
    QUIZ_MASTERY = "quiz_mastery"
    FORUM_HELPER = "forum_helper"
    CODE_CHALLENGE = "code_challenge"


@dataclass
class DailyQuest:
    quest_id: str
    title: str
    category: QuestCategory
    required_count: int
    current_progress: int = 0
    xp_reward: int = 50
    is_completed: bool = False


@dataclass
class GamifiedUserProfile:
    user_id: str
    current_xp: int = 0
    current_level: int = 1
    current_streak_days: int = 0
    last_activity_date: date = field(default_factory=date.today)
    active_quests: List[DailyQuest] = field(default_factory=list)


class GamificationProgressionEngine:
    """Calculates RPG-style XP leveling curves and daily quest completions."""

    @classmethod
    def calculate_level_from_xp(cls, total_xp: int) -> int:
        """Level = floor(sqrt(XP / 100)) + 1."""
        if total_xp <= 0:
            return 1
        return int(math.sqrt(total_xp / 100.0)) + 1

    @classmethod
    def update_activity_streak(cls, profile: GamifiedUserProfile, today: Optional[date] = None) -> GamifiedUserProfile:
        t = today or date.today()
        if profile.last_activity_date == t:
            return profile

        if profile.last_activity_date == (t - timedelta(days=1)):
            profile.current_streak_days += 1
        else:
            profile.current_streak_days = 1

        profile.last_activity_date = t
        return profile
