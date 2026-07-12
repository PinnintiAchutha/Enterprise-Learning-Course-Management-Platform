"""Bloom's Revised Taxonomy Cognitive Classification Engine."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


class BloomTaxonomyLevel(int, Enum):
    REMEMBER = 1    # Knowledge retrieval (Define, List, Recall)
    UNDERSTAND = 2  # Comprehension (Explain, Summarize, Classify)
    APPLY = 3       # Execution (Calculate, Implement, Solve)
    ANALYZE = 4     # Differentiation (Compare, Deconstruct, Contrast)
    EVALUATE = 5    # Judgment (Critique, Defend, Assess)
    CREATE = 6      # Synthesis (Design, Construct, Formulate)


class BloomTaxonomyClassifier:
    """Classifies questions by cognitive depth using action verbs and NLP heuristics."""

    VERB_LEXICON: Dict[BloomTaxonomyLevel, Set[str]] = {
        BloomTaxonomyLevel.REMEMBER: {
            "define", "list", "name", "recall", "identify", "state", "match", "recognize", "label", "select"
        },
        BloomTaxonomyLevel.UNDERSTAND: {
            "explain", "summarize", "describe", "interpret", "classify", "compare", "paraphrase", "discuss", "illustrate"
        },
        BloomTaxonomyLevel.APPLY: {
            "calculate", "compute", "solve", "implement", "execute", "demonstrate", "modify", "operate", "use"
        },
        BloomTaxonomyLevel.ANALYZE: {
            "analyze", "contrast", "differentiate", "distinguish", "deconstruct", "investigate", "categorize", "examine"
        },
        BloomTaxonomyLevel.EVALUATE: {
            "evaluate", "critique", "judge", "assess", "defend", "justify", "appraise", "validate", "rate"
        },
        BloomTaxonomyLevel.CREATE: {
            "design", "create", "construct", "formulate", "develop", "devise", "author", "synthesize", "generate"
        },
    }

    @classmethod
    def classify_question_text(cls, question_text: str) -> BloomTaxonomyLevel:
        """Heuristic classification based on keyword matching."""
        words = set(re_word.lower() for re_word in question_text.split() if len(re_word) > 2)
        
        # Check from highest cognitive level to lowest
        for level in sorted(BloomTaxonomyLevel, key=lambda l: l.value, reverse=True):
            lexicon = cls.VERB_LEXICON[level]
            if words & lexicon:
                return level

        return BloomTaxonomyLevel.UNDERSTAND  # Default fallback level
