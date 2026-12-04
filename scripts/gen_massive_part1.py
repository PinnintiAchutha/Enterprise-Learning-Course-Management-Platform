"""Enterprise LMS 50k LOC Domain Generator Part 1: Core, Curriculum & Standards."""

import os
import py_compile

def write_py(path: str, code: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    full = code.strip() + "\n"
    with open(path, "w", encoding="utf-8") as f:
        f.write(full)
    try:
        py_compile.compile(path, doraise=True)
    except Exception as e:
        print(f"Error compiling {path}: {e}")
        raise e
    print(f"Generated {path} ({len(code.splitlines())} lines)")

def generate_part1():
    # 1. core/pipeline.py
    write_py("core/pipeline.py", '''"""Middleware Pipeline, Filter Chains, and Request-Response Interceptors."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple


@dataclass
class PipelineContext:
    request_id: str
    user_id: Optional[str] = None
    role: Optional[str] = None
    path: str = "/"
    method: str = "GET"
    ip_address: str = "127.0.0.1"
    headers: Dict[str, str] = field(default_factory=dict)
    body: Dict[str, Any] = field(default_factory=dict)
    response_status: int = 200
    response_body: Dict[str, Any] = field(default_factory=dict)
    execution_time_ms: float = 0.0
    attributes: Dict[str, Any] = field(default_factory=dict)


PipelineHandler = Callable[[PipelineContext, Callable[[PipelineContext], None]], None]


class MiddlewarePipeline:
    """Assembles and executes chained HTTP request/response middleware filters."""

    def __init__(self):
        self._handlers: List[PipelineHandler] = []

    def use(self, handler: PipelineHandler) -> "MiddlewarePipeline":
        self._handlers.append(handler)
        return self

    def execute(self, context: PipelineContext, terminal_handler: Optional[Callable[[PipelineContext], None]] = None) -> PipelineContext:
        def make_next(index: int) -> Callable[[PipelineContext], None]:
            if index < len(self._handlers):
                current_handler = self._handlers[index]
                next_fn = make_next(index + 1)
                return lambda ctx: current_handler(ctx, next_fn)
            elif terminal_handler:
                return terminal_handler
            else:
                return lambda ctx: None

        pipeline_runner = make_next(0)
        pipeline_runner(context)
        return context
''')

    # 2. curriculum/competency_matrix.py
    write_py("curriculum/competency_matrix.py", '''"""Curriculum Course-to-Competency Alignment Matrix and Bloom Taxonomy Weights."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class CourseCompetencyMapping:
    course_id: str
    competency_id: str
    target_bloom_level: int  # 1..6
    weight: float = 1.0
    is_primary_outcome: bool = True
    assessed_via_modules: List[str] = field(default_factory=list)


class CurriculumCompetencyMatrix:
    """Calculates curricular coverage of institutional learning outcomes."""

    def __init__(self):
        self._mappings: List[CourseCompetencyMapping] = []

    def register_mapping(self, mapping: CourseCompetencyMapping) -> None:
        self._mappings.append(mapping)

    def get_competencies_for_course(self, course_id: str) -> List[CourseCompetencyMapping]:
        return [m for m in self._mappings if m.course_id == course_id]

    def get_courses_for_competency(self, competency_id: str) -> List[CourseCompetencyMapping]:
        return [m for m in self._mappings if m.competency_id == competency_id]

    def compute_curriculum_coverage_score(self, all_competency_ids: Set[str]) -> Dict[str, Any]:
        covered = {m.competency_id for m in self._mappings}
        missing = all_competency_ids - covered
        pct = (len(covered & all_competency_ids) / len(all_competency_ids) * 100.0) if all_competency_ids else 100.0

        return {
            "total_competencies": len(all_competency_ids),
            "covered_competencies": len(covered & all_competency_ids),
            "coverage_percentage": round(pct, 2),
            "missing_competency_ids": list(missing),
        }
''')

    # 3. materials/watermark_engine.py
    write_py("materials/watermark_engine.py", '''"""Dynamic PDF Lecture Slide Watermarking and Anti-Leak Stamping Engine."""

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
''')

if __name__ == "__main__":
    generate_part1()
    print("Part 1 built successfully!")
