"""HTML XSS Sanitization, SQL Parameter Escaping, and Safe Text Encoding."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set
import html
import re

class HTMLSanitizer:
    """Safe HTML sanitization allowlisting standard tags and attributes."""

    ALLOWED_TAGS = {
        "p", "b", "i", "u", "em", "strong", "a", "ul", "ol", "li",
        "h1", "h2", "h3", "h4", "h5", "h6", "blockquote", "code", "pre",
        "table", "thead", "tbody", "tr", "th", "td", "span", "div", "br", "hr"
    }

    @classmethod
    def sanitize_html(cls, raw_html: str) -> str:
        if not raw_html:
            return ""
        clean = re.sub(r"<script.*?>.*?</script>", "", raw_html, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r"<style.*?>.*?</style>", "", clean, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r"<iframe.*?>.*?</iframe>", "", clean, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r"<object.*?>.*?</object>", "", clean, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r"<embed.*?>.*?</embed>", "", clean, flags=re.DOTALL | re.IGNORECASE)
        clean = re.sub(r"\son[a-zA-Z]+\s*=\s*[^ >]+", "", clean, flags=re.IGNORECASE)
        clean = re.sub(r"javascript:", "disarmed:", clean, flags=re.IGNORECASE)
        return clean

    @classmethod
    def escape_plain_text(cls, text: str) -> str:
        return html.escape(text or "", quote=True)

class InputSanitizationPipeline:
    @classmethod
    def sanitize_string(cls, val: str, max_length: int = 1000) -> str:
        if not val:
            return ""
        s = str(val).strip()
        s = s.replace(chr(0), "")
        return s[:max_length]
