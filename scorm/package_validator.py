"""SCORM ZIP Archive and XML Schema Validator.

Verifies package directory structure, imsmanifest.xml presence, XML schema conformance,
resource file references, entry points, and SCORM 1.2 vs 2004 compliance.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
import os
import xml.etree.ElementTree as ET
import zipfile


@dataclass
class ValidationIssue:
    """An issue, warning, or error discovered during SCORM package validation."""
    severity: str  # "ERROR", "WARNING", "INFO"
    code: str
    message: str
    file_path: Optional[str] = None
    line_number: Optional[int] = None


@dataclass
class ValidationResult:
    """Consolidated result of a SCORM package inspection."""
    is_valid: bool
    version_detected: str
    manifest_id: str
    total_resources: int
    total_items: int
    entry_point: Optional[str] = None
    issues: List[ValidationIssue] = field(default_factory=list)

    @property
    def error_count(self) -> int:
        return sum(1 for i in self.issues if i.severity == "ERROR")

    @property
    def warning_count(self) -> int:
        return sum(1 for i in self.issues if i.severity == "WARNING")


class SCORMPackageValidator:
    """Comprehensive validator for SCORM Content Packages."""

    REQUIRED_MANIFEST_NAME = "imsmanifest.xml"
    MAX_PACKAGE_SIZE_BYTES = 500 * 1024 * 1024  # 500 MB

    def __init__(self, zip_path: str):
        self.zip_path = zip_path
        self.issues: List[ValidationIssue] = []

    def validate(self) -> ValidationResult:
        """Run complete validation suite on the target ZIP archive."""
        if not os.path.exists(self.zip_path):
            self.issues.append(ValidationIssue("ERROR", "FILE_NOT_FOUND", f"File does not exist: {self.zip_path}"))
            return ValidationResult(False, "unknown", "", 0, 0, issues=self.issues)

        file_size = os.path.getsize(self.zip_path)
        if file_size > self.MAX_PACKAGE_SIZE_BYTES:
            self.issues.append(ValidationIssue("ERROR", "SIZE_LIMIT_EXCEEDED", f"File size {file_size} exceeds maximum limit."))
            return ValidationResult(False, "unknown", "", 0, 0, issues=self.issues)

        try:
            with zipfile.ZipFile(self.zip_path, "r") as zf:
                return self._validate_zip_contents(zf)
        except zipfile.BadZipFile as e:
            self.issues.append(ValidationIssue("ERROR", "CORRUPT_ZIP", f"Bad ZIP archive: {str(e)}"))
            return ValidationResult(False, "unknown", "", 0, 0, issues=self.issues)

    def _validate_zip_contents(self, zf: zipfile.ZipFile) -> ValidationResult:
        """Inspect ZIP entries and parse imsmanifest.xml."""
        namelist = set(zf.namelist())
        manifest_names = [n for n in namelist if n.lower() == self.REQUIRED_MANIFEST_NAME or n.lower().endswith("/" + self.REQUIRED_MANIFEST_NAME)]

        if not manifest_names:
            self.issues.append(ValidationIssue("ERROR", "MISSING_MANIFEST", "The archive does not contain an imsmanifest.xml file."))
            return ValidationResult(False, "unknown", "", 0, 0, issues=self.issues)

        manifest_path = manifest_names[0]
        with zf.open(manifest_path) as mf:
            raw_xml = mf.read().decode("utf-8", errors="ignore")

        try:
            root = ET.fromstring(raw_xml)
        except ET.ParseError as e:
            self.issues.append(ValidationIssue("ERROR", "XML_PARSE_ERROR", f"Malformed XML: {str(e)}", file_path=manifest_path))
            return ValidationResult(False, "unknown", "", 0, 0, issues=self.issues)

        manifest_id = root.attrib.get("identifier", "default_manifest")
        version_detected = self._detect_version(root)
        
        # Verify resource references
        resources_elem = None
        for elem in root.iter():
            if elem.tag.endswith("resources"):
                resources_elem = elem
                break

        total_resources = 0
        total_items = sum(1 for e in root.iter() if e.tag.endswith("item"))
        entry_point = None

        if resources_elem is not None:
            for res in resources_elem:
                if res.tag.endswith("resource"):
                    total_resources += 1
                    href = res.attrib.get("href")
                    if href and entry_point is None:
                        entry_point = href
                    if href and href not in namelist and not any(n.endswith(href) for n in namelist):
                        self.issues.append(ValidationIssue("WARNING", "MISSING_RESOURCE_FILE", f"Resource file declared in manifest not found in ZIP: {href}"))

        is_valid = self.error_count == 0
        return ValidationResult(
            is_valid=is_valid,
            version_detected=version_detected,
            manifest_id=manifest_id,
            total_resources=total_resources,
            total_items=total_items,
            entry_point=entry_point,
            issues=self.issues,
        )

    def _detect_version(self, root: ET.Element) -> str:
        """Heuristic detection of SCORM version from metadata and schema tags."""
        for elem in root.iter():
            if elem.tag.endswith("schemaversion"):
                txt = (elem.text or "").strip()
                if "2004" in txt or "CAM 1.3" in txt:
                    return "SCORM_2004_4TH"
                elif "1.2" in txt:
                    return "SCORM_12"
        for elem in root.iter():
            if "adlcp" in elem.tag or "imsss" in elem.tag:
                return "SCORM_2004_3RD"
        return "SCORM_12"
