"""Document Extraction and Full-Text Indexing Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import io
import re


@dataclass
class ParsedDocumentContent:
    file_name: str
    mime_type: str
    extracted_text: str
    word_count: int
    char_count: int
    headings: List[str]


class DocumentTextParser:
    """Extracts text content and headings from educational documents."""

    @classmethod
    def parse_markdown_or_text(cls, file_name: str, content: str) -> ParsedDocumentContent:
        lines = content.splitlines()
        headings = []
        for line in lines:
            m = re.match(r'^#{1,6}\s+(.*)', line.strip())
            if m:
                headings.append(m.group(1).strip())

        words = re.findall(r'\b\w+\b', content)
        return ParsedDocumentContent(
            file_name=file_name,
            mime_type="text/markdown" if file_name.endswith(".md") else "text/plain",
            extracted_text=content,
            word_count=len(words),
            char_count=len(content),
            headings=headings,
        )
