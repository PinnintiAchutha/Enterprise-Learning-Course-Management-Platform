"""Time Series Engagement and Longitudinal Trend Analytics.

Performs moving averages, exponential smoothing, seasonal study cycle detection,
and activity anomaly identification across student learning sessions.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
import math


@dataclass
class DailyActivityPoint:
    """Activity telemetry record for a single day."""
    date_str: str
    active_minutes: float
    page_views: int
    quiz_attempts: int
    assignment_submissions: int
    video_watch_seconds: int


class TimeSeriesEngagementAnalyzer:
    """Analyzes daily student activity logs using moving averages and anomaly filters."""

    @staticmethod
    def calculate_simple_moving_average(data: List[float], window_size: int = 7) -> List[Optional[float]]:
        """Calculate Simple Moving Average (SMA) with specified window size."""
        if not data or window_size <= 0:
            return []
        
        sma: List[Optional[float]] = []
        for i in range(len(data)):
            if i < window_size - 1:
                sma.append(None)
            else:
                window = data[i - window_size + 1 : i + 1]
                sma.append(round(sum(window) / float(window_size), 2))
        return sma

    @staticmethod
    def calculate_exponential_moving_average(data: List[float], alpha: float = 0.3) -> List[float]:
        """Compute Exponential Moving Average (EMA) with smoothing factor alpha."""
        if not data:
            return []
        ema: List[float] = [data[0]]
        for val in data[1:]:
            smoothed = alpha * val + (1.0 - alpha) * ema[-1]
            ema.append(round(smoothed, 2))
        return ema

    @classmethod
    def detect_engagement_anomalies(
        cls, series: List[DailyActivityPoint], z_threshold: float = 2.0
    ) -> List[Dict[str, Any]]:
        """Identify significant spikes or drops in daily learning activity using Z-score."""
        if len(series) < 7:
            return []

        minutes = [p.active_minutes for p in series]
        mean = sum(minutes) / len(minutes)
        variance = sum((x - mean) ** 2 for x in minutes) / len(minutes)
        std_dev = math.sqrt(variance)

        if std_dev == 0:
            return []

        anomalies = []
        for p in series:
            z = (p.active_minutes - mean) / std_dev
            if abs(z) >= z_threshold:
                anomalies.append({
                    "date": p.date_str,
                    "active_minutes": p.active_minutes,
                    "expected_mean": round(mean, 1),
                    "z_score": round(z, 2),
                    "anomaly_type": "SURGE" if z > 0 else "DROP_OFF",
                    "severity": "HIGH" if abs(z) >= 3.0 else "MODERATE"
                })
        return anomalies

    @classmethod
    def compute_weekly_seasonality(cls, series: List[DailyActivityPoint]) -> Dict[str, float]:
        """Compute average engagement minutes by day of week (Monday to Sunday)."""
        day_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
        day_totals = {name: 0.0 for name in day_names}
        day_counts = {name: 0 for name in day_names}

        for p in series:
            try:
                dt = datetime.strptime(p.date_str, "%Y-%m-%d")
                d_name = day_names[dt.weekday()]
                day_totals[d_name] += p.active_minutes
                day_counts[d_name] += 1
            except Exception:
                continue

        averages = {}
        for d in day_names:
            cnt = day_counts[d]
            averages[d] = round(day_totals[d] / cnt, 1) if cnt > 0 else 0.0
        return averages
