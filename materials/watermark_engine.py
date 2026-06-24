"""Dynamic PDF Lecture Slide Watermarking and Anti-Leak Stamping Engine."""

from dataclasses import dataclass
from typing import Any, Dict, Optional
import io
from reportlab.lib import colors
from reportlab.pdfgen import canvas


@dataclass
class WatermarkConfig:
    text: str
    opacity: float = 0.15
    font_size: int = 36
    rotation_angle: float = 45.0
    color_hex: str = "#64748B"


class PDFWatermarkEngine:
    """Generates transparent overlay watermarks with student ID and timestamp."""

    @classmethod
    def generate_watermark_overlay_pdf(cls, width: float, height: float, config: WatermarkConfig) -> bytes:
        buf = io.BytesIO()
        c = canvas.Canvas(buf, pagesize=(width, height))

        c.saveState()
        c.setFont("Helvetica-Bold", config.font_size)
        c.setFillColor(colors.HexColor(config.color_hex), alpha=config.opacity)

        c.translate(width / 2.0, height / 2.0)
        c.rotate(config.rotation_angle)

        c.drawCentredString(0, 0, config.text)
        c.restoreState()

        c.showPage()
        c.save()
        return buf.getvalue()
