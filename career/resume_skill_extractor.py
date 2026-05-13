"""Resume Skill Extractor and Job Vacancy Competency Matcher."""

from dataclasses import dataclass
from typing import Any, Dict, List, Set
import re


@dataclass
class SkillMatchReport:
    """Comparison between student acquired skills and target job requirements."""
    matched_skills: List[str]
    missing_skills: List[str]
    match_percentage: float
    recommended_courses: List[str]


class ResumeSkillExtractor:
    """Extracts industry competencies from student resumes and matches target careers."""

    DEFAULT_ONTOLOGY: Set[str] = {
        "python", "flask", "django", "sqlalchemy", "javascript", "react", "html5", "css3",
        "sql", "git", "docker", "kubernetes", "rest api", "machine learning", "data structures",
        "algorithms", "cybersecurity", "scorm", "xapi", "pytest", "unit testing"
    }

    COURSE_RECOMMENDATIONS: Dict[str, str] = {
        "machine learning": "AI-301: Deep Learning & Neural Networks",
        "cybersecurity": "SEC-201: Network Security & Cryptography",
        "python": "CS-101: Introduction to Computer Science",
        "sql": "DB-101: Relational Database Architecture",
        "react": "WEB-201: Full Stack Web Applications",
    }

    @classmethod
    def extract_skills_from_text(cls, text: str) -> Set[str]:
        """Extract matching skill keywords from plain text or resume string."""
        normalized = text.lower()
        found = set()
        for skill in cls.DEFAULT_ONTOLOGY:
            pattern = r"" + re.escape(skill) + r""
            if re.search(pattern, normalized):
                found.add(skill)
        return found

    @classmethod
    def match_job_profile(cls, student_skills: Set[str], required_skills: Set[str]) -> SkillMatchReport:
        """Calculate alignment score between candidate skills and job vacancy."""
        if not required_skills:
            return SkillMatchReport([], [], 100.0, [])

        matched = sorted(list(student_skills.intersection(required_skills)))
        missing = sorted(list(required_skills.difference(student_skills)))

        match_pct = round((len(matched) / float(len(required_skills))) * 100.0, 1)

        recommended = []
        for m in missing:
            if m in cls.COURSE_RECOMMENDATIONS:
                recommended.append(cls.COURSE_RECOMMENDATIONS[m])

        return SkillMatchReport(
            matched_skills=matched,
            missing_skills=missing,
            match_percentage=match_pct,
            recommended_courses=list(dict.fromkeys(recommended))
        )
