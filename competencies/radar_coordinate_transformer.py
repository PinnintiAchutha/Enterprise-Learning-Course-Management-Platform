"""Radar/Spider Chart Geometric Coordinate Transformer."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import math


@dataclass
class RadarPoint:
    axis_name: str
    value: float
    x: float
    y: float


class RadarCoordinateTransformer:
    """Computes (x, y) canvas coordinates for multi-axis radar charts."""

    @classmethod
    def transform_to_coordinates(
        cls,
        axis_values: List[Tuple[str, float]], # (axis_name, value [0.0, 1.0])
        center_x: float = 200.0,
        center_y: float = 200.0,
        radius: float = 150.0,
    ) -> List[RadarPoint]:
        n = len(axis_values)
        if n == 0:
            return []

        points = []
        angle_step = (2 * math.pi) / n

        for i, (axis_name, val) in enumerate(axis_values):
            angle = i * angle_step - (math.pi / 2.0)  # Start at top (12 o'clock)
            r = radius * max(0.0, min(1.0, val))
            x = center_x + r * math.cos(angle)
            y = center_y + r * math.sin(angle)
            points.append(RadarPoint(axis_name, val, round(x, 2), round(y, 2)))

        return points
