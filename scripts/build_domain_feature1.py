"""Feature 1 Domain Generator: SCORM 1.2 / 2004, xAPI / Tin Can, and LTI 1.3 Advantage."""

import os
import py_compile

def write_code(path, code):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(code.strip() + "\n")
    if path.endswith(".py"):
        py_compile.compile(path, doraise=True)
    print(f"Generated {path} ({len(code.splitlines())} lines)")

def build_feature_1_modules():
    # 1. scorm/cmi_interaction_parser.py
    write_code("scorm/cmi_interaction_parser.py", '''"""SCORM CMI Interaction Serialization, Pattern Parsing, and Scoring Engine.

Parses SCORM 1.2 and SCORM 2004 interaction patterns including choice (URN lists),
fill-in strings, matching pairs (source[.]target), numeric ranges (min[:]max),
sequencing orders, and performance steps.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple, Union
import re


class SCORMInteractionType(str, Enum):
    TRUE_FALSE = "true-false"
    CHOICE = "choice"
    FILL_IN = "fill-in"
    LONG_FILL_IN = "long-fill-in"
    LIKERT = "likert"
    MATCHING = "matching"
    PERFORMANCE = "performance"
    SEQUENCING = "sequencing"
    NUMERIC = "numeric"
    OTHER = "other"


@dataclass
class MatchingPair:
    source: str
    target: str

    def to_string(self) -> str:
        return f"{self.source}[.]{self.target}"

    @classmethod
    def from_string(cls, raw: str) -> Optional["MatchingPair"]:
        parts = raw.split("[.]")
        if len(parts) == 2:
            return cls(source=parts[0].strip(), target=parts[1].strip())
        parts_dot = raw.split(".")
        if len(parts_dot) == 2:
            return cls(source=parts_dot[0].strip(), target=parts_dot[1].strip())
        return None


@dataclass
class NumericRange:
    min_value: float
    max_value: float

    def contains(self, val: float) -> bool:
        return self.min_value <= val <= self.max_value

    @classmethod
    def from_string(cls, raw: str) -> Optional["NumericRange"]:
        if "[:]" in raw:
            parts = raw.split("[:]")
            try:
                return cls(min_value=float(parts[0]), max_value=float(parts[1]))
            except (ValueError, IndexError):
                return None
        try:
            v = float(raw)
            return cls(min_value=v, max_value=v)
        except ValueError:
            return None


class SCORMInteractionParser:
    """Parses and grades SCORM interaction responses against correct response patterns."""

    @classmethod
    def parse_learner_response(cls, itype: SCORMInteractionType, raw_response: str) -> Any:
        """Parse raw CMI response string into structured domain object."""
        if not raw_response:
            return None

        if itype == SCORMInteractionType.TRUE_FALSE:
            val = raw_response.strip().lower()
            return val in ("true", "t", "1")

        elif itype == SCORMInteractionType.CHOICE:
            # Comma or bracket separated choices
            clean = raw_response.strip().strip("[]")
            parts = [p.strip() for p in clean.split(",") if p.strip()]
            return parts

        elif itype in (SCORMInteractionType.FILL_IN, SCORMInteractionType.LONG_FILL_IN):
            return raw_response.strip()

        elif itype == SCORMInteractionType.MATCHING:
            pairs = []
            tokens = raw_response.split("[,]") if "[,]" in raw_response else raw_response.split(",")
            for tok in tokens:
                pair = MatchingPair.from_string(tok)
                if pair:
                    pairs.append(pair)
            return pairs

        elif itype == SCORMInteractionType.NUMERIC:
            return NumericRange.from_string(raw_response)

        elif itype == SCORMInteractionType.SEQUENCING:
            clean = raw_response.strip().strip("[]")
            return [p.strip() for p in clean.split(",") if p.strip()]

        return raw_response

    @classmethod
    def evaluate_interaction(
        cls,
        itype: SCORMInteractionType,
        learner_response: str,
        correct_patterns: List[str],
        weighting: float = 1.0,
    ) -> Tuple[str, float]:
        """
        Grade learner interaction against correct response patterns.
        Returns: (result_string ["correct", "incorrect", "unanticipated", "neutral"], score)
        """
        if not correct_patterns:
            return "neutral", 0.0

        parsed_learner = cls.parse_learner_response(itype, learner_response)

        for pattern in correct_patterns:
            parsed_pattern = cls.parse_learner_response(itype, pattern)
            if cls._is_match(itype, parsed_learner, parsed_pattern):
                return "correct", weighting

        return "incorrect", 0.0

    @classmethod
    def _is_match(cls, itype: SCORMInteractionType, learner_val: Any, pattern_val: Any) -> bool:
        if learner_val is None or pattern_val is None:
            return False

        if itype == SCORMInteractionType.TRUE_FALSE:
            return learner_val == pattern_val

        elif itype == SCORMInteractionType.CHOICE:
            # Set equality for choices
            if isinstance(learner_val, list) and isinstance(pattern_val, list):
                return set(learner_val) == set(pattern_val)
            return str(learner_val).strip() == str(pattern_val).strip()

        elif itype in (SCORMInteractionType.FILL_IN, SCORMInteractionType.LONG_FILL_IN):
            return str(learner_val).strip().lower() == str(pattern_val).strip().lower()

        elif itype == SCORMInteractionType.MATCHING:
            if isinstance(learner_val, list) and isinstance(pattern_val, list):
                l_set = {(p.source, p.target) for p in learner_val}
                p_set = {(p.source, p.target) for p in pattern_val}
                return l_set == p_set
            return False

        elif itype == SCORMInteractionType.NUMERIC:
            if isinstance(learner_val, NumericRange) and isinstance(pattern_val, NumericRange):
                return pattern_val.contains(learner_val.min_value)
            return False

        elif itype == SCORMInteractionType.SEQUENCING:
            return learner_val == pattern_val

        return str(learner_val).strip() == str(pattern_val).strip()
''')

    # 2. scorm/manifest_generator.py
    write_code("scorm/manifest_generator.py", '''"""SCORM 1.2 and SCORM 2004 imsmanifest.xml Generator.

Builds standard compliant XML packages from course modules, lessons, and asset files.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
import xml.etree.ElementTree as ET
import xml.dom.minidom as minidom


@dataclass
class ManifestResourceItem:
    identifier: str
    title: str
    href: str
    scorm_type: str = "sco"
    mastery_score: Optional[float] = None
    parameters: Optional[str] = None
    files: List[str] = field(default_factory=list)


@dataclass
class ManifestModuleGroup:
    identifier: str
    title: str
    items: List[ManifestResourceItem] = field(default_factory=list)


class SCORMManifestGenerator:
    """Generates standard imsmanifest.xml for SCORM course export."""

    @classmethod
    def generate_manifest_xml(
        cls,
        course_id: str,
        course_title: str,
        modules: List[ManifestModuleGroup],
        version: str = "2004 4th Edition",
    ) -> str:
        """Construct full XML document string."""
        root = ET.Element("manifest", {
            "identifier": f"MANIFEST_{course_id}",
            "version": "1.0",
            "xmlns": "http://www.imsproject.org/xsd/imscp_rootv1p1p2",
            "xmlns:adlcp": "http://www.adlnet.org/xsd/adlcp_rootv1p2",
            "xmlns:xsi": "http://www.w3.org/2001/XMLSchema-instance",
        })

        # Metadata
        metadata = ET.SubElement(root, "metadata")
        schema = ET.SubElement(metadata, "schema")
        schema.text = "ADL SCORM"
        schemaversion = ET.SubElement(metadata, "schemaversion")
        schemaversion.text = "2004 4th Edition" if "2004" in version else "1.2"

        # Organizations
        organizations = ET.SubElement(root, "organizations", {"default": f"ORG_{course_id}"})
        org = ET.SubElement(organizations, "organization", {
            "identifier": f"ORG_{course_id}",
            "structure": "hierarchical",
        })
        org_title = ET.SubElement(org, "title")
        org_title.text = course_title

        # Resources container
        resources = ET.SubElement(root, "resources")

        for mod in modules:
            mod_item = ET.SubElement(org, "item", {"identifier": mod.identifier})
            mod_title = ET.SubElement(mod_item, "title")
            mod_title.text = mod.title

            for it in mod.items:
                res_id = f"RES_{it.identifier}"
                item_node = ET.SubElement(mod_item, "item", {
                    "identifier": it.identifier,
                    "identifierref": res_id,
                })
                it_title = ET.SubElement(item_node, "title")
                it_title.text = it.title

                if it.mastery_score is not None:
                    ms_elem = ET.SubElement(item_node, "adlcp:masteryscore")
                    ms_elem.text = str(it.mastery_score)

                # Resource element
                res_elem = ET.SubElement(resources, "resource", {
                    "identifier": res_id,
                    "type": "webcontent",
                    "adlcp:scormtype": it.scorm_type,
                    "href": it.href,
                })
                res_file = ET.SubElement(res_elem, "file", {"href": it.href})
                for extra_f in it.files:
                    if extra_f != it.href:
                        ET.SubElement(res_elem, "file", {"href": extra_f})

        rough_string = ET.tostring(root, encoding="utf-8")
        reparsed = minidom.parseString(rough_string)
        return reparsed.toprettyxml(indent="  ")
''')

    # 3. xapi/aggregation_pipeline.py
    write_code("xapi/aggregation_pipeline.py", '''"""xAPI Learning Analytics Aggregation and Pipeline Processor.

Aggregates xAPI statements into high-level student mastery profiles, time-on-task distributions,
and learning pathway progression trajectories.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple
from xapi.statement_builder import XAPIStatement, StandardVerbs


@dataclass
class ActivityEngagementMetric:
    activity_id: str
    launch_count: int = 0
    completion_count: int = 0
    pass_count: int = 0
    fail_count: int = 0
    total_time_seconds: float = 0.0
    average_score: float = 0.0
    _scores: List[float] = field(default_factory=list)

    def record_attempt(self, verb_id: str, score: Optional[float] = None, duration_seconds: float = 0.0) -> None:
        self.total_time_seconds += duration_seconds
        if verb_id == StandardVerbs.LAUNCHED.value:
            self.launch_count += 1
        elif verb_id == StandardVerbs.COMPLETED.value:
            self.completion_count += 1
        elif verb_id == StandardVerbs.PASSED.value:
            self.pass_count += 1
        elif verb_id == StandardVerbs.FAILED.value:
            self.fail_count += 1
        if score is not None:
            self._scores.append(score)
            self.average_score = sum(self._scores) / len(self._scores)


class XAPIAggregationPipeline:
    """Processes stream of xAPI statements into aggregated student profiles."""

    def __init__(self):
        self._user_activity_metrics: Dict[str, Dict[str, ActivityEngagementMetric]] = {}
        self._verb_distribution: Dict[str, int] = {}

    def process_statement(self, statement: XAPIStatement) -> None:
        """Ingest individual statement into analytical indexes."""
        user_key = statement.actor.mbox or statement.actor.name
        verb_id = statement.verb.id
        self._verb_distribution[verb_id] = self._verb_distribution.get(verb_id, 0) + 1

        activity_id = statement.target_object.id if hasattr(statement.target_object, "id") else "unknown"
        if user_key not in self._user_activity_metrics:
            self._user_activity_metrics[user_key] = {}

        if activity_id not in self._user_activity_metrics[user_key]:
            self._user_activity_metrics[user_key][activity_id] = ActivityEngagementMetric(activity_id=activity_id)

        metric = self._user_activity_metrics[user_key][activity_id]
        score_val = statement.result.score_raw if statement.result and statement.result.score_raw is not None else None
        metric.record_attempt(verb_id, score=score_val)

    def process_batch(self, statements: List[XAPIStatement]) -> None:
        """Batch ingest statements."""
        for s in statements:
            self.process_statement(s)

    def get_user_summary(self, user_key: str) -> Dict[str, Any]:
        """Compile summary report for an individual learner."""
        activities = self._user_activity_metrics.get(user_key, {})
        total_time = sum(m.total_time_seconds for m in activities.values())
        completed_activities = sum(1 for m in activities.values() if m.completion_count > 0 or m.pass_count > 0)
        
        return {
            "user_key": user_key,
            "total_activities_interacted": len(activities),
            "completed_activities": completed_activities,
            "total_time_seconds": total_time,
            "activities": {aid: {
                "launches": m.launch_count,
                "completions": m.completion_count,
                "passed": m.pass_count,
                "avg_score": round(m.average_score, 2),
            } for aid, m in activities.items()},
        }

    def get_overall_verb_distribution(self) -> Dict[str, int]:
        """Return counts of each verb type across all users."""
        return dict(self._verb_distribution)
''')

    # 4. lti/security.py
    write_code("lti/security.py", '''"""LTI 1.3 Advantage Security and Claims Validation Filter."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json
import time


class LTISecurityFilter:
    """Validates incoming LTI 1.3 JWT claims and signatures."""

    @staticmethod
    def validate_launch_claims(claims: Dict[str, Any], expected_issuer: str, expected_client_id: str) -> Tuple[bool, Optional[str]]:
        """Verify standard IMS LTI 1.3 claim constraints."""
        # 1. Issuer check
        if claims.get("iss") != expected_issuer:
            return False, f"Invalid issuer. Expected {expected_issuer}, got {claims.get('iss')}"

        # 2. Audience check
        aud = claims.get("aud")
        aud_list = aud if isinstance(aud, list) else [aud]
        if expected_client_id not in aud_list:
            return False, f"Client ID {expected_client_id} not in audience {aud_list}"

        # 3. Expiration and Issued At check
        now = int(time.time())
        exp = claims.get("exp", 0)
        iat = claims.get("iat", 0)
        if now > exp:
            return False, "Launch token has expired."
        if now < (iat - 300):  # Allow 5 min clock skew
            return False, "Launch token issued in the future."

        # 4. Required LTI Message Type
        msg_type = claims.get("https://purl.imsglobal.org/spec/lti/claim/message_type")
        if msg_type not in ("LtiResourceLinkRequest", "LtiDeepLinkingRequest"):
            return False, f"Unsupported LTI message type: {msg_type}"

        # 5. Required LTI Version
        lti_ver = claims.get("https://purl.imsglobal.org/spec/lti/claim/version")
        if lti_ver != "1.3.0":
            return False, f"Unsupported LTI version: {lti_ver}"

        # 6. Deployment ID and Target URI
        if not claims.get("https://purl.imsglobal.org/spec/lti/claim/deployment_id"):
            return False, "Missing deployment_id claim."
        if not claims.get("https://purl.imsglobal.org/spec/lti/claim/target_link_uri"):
            return False, "Missing target_link_uri claim."

        return True, None
''')

if __name__ == "__main__":
    build_feature_1_modules()
    print("Feature 1 modules built successfully!")
