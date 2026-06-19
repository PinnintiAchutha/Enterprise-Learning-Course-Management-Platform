"""Video Timeline Analytics and Watch Interval Tracker."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

@dataclass
class VideoPlaybackInterval:
    """A contiguous interval of video viewed by a student."""
    start_seconds: float
    end_seconds: float
    playback_rate: float = 1.0

class VideoWatchSessionTracker:
    """Calculates true coverage percentage across non-linear video seeking and scrubbing."""

    def __init__(self, video_duration_seconds: float, completion_threshold: float = 0.90):
        self.duration = video_duration_seconds
        self.threshold = completion_threshold
        self.intervals: List[VideoPlaybackInterval] = []

    def record_interval(self, start: float, end: float, rate: float = 1.0) -> None:
        """Log continuous playback interval."""
        s = max(0.0, min(self.duration, start))
        e = max(0.0, min(self.duration, end))
        if e > s:
            self.intervals.append(VideoPlaybackInterval(s, e, rate))

    def compute_unique_watch_percentage(self) -> float:
        """Merge overlapping intervals to compute exact unique watched seconds."""
        if self.duration <= 0.0 or not self.intervals:
            return 0.0

        sorted_ivs = sorted(self.intervals, key=lambda i: i.start_seconds)
        merged: List[Tuple[float, float]] = []

        for iv in sorted_ivs:
            if not merged:
                merged.append((iv.start_seconds, iv.end_seconds))
            else:
                last_s, last_e = merged[-1]
                if iv.start_seconds <= last_e:
                    merged[-1] = (last_s, max(last_e, iv.end_seconds))
                else:
                    merged.append((iv.start_seconds, iv.end_seconds))

        unique_seconds = sum(e - s for s, e in merged)
        pct = min(1.0, unique_seconds / self.duration)
        return round(pct * 100.0, 2)

    def is_completed(self) -> bool:
        return (self.compute_unique_watch_percentage() / 100.0) >= self.threshold
