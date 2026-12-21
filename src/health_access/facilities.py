"""Facility normalisation and matching rules, as Spark column expressions."""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

# Words that say what a facility is, not which one it is. Removing them lets
# "Black Lion Hospital" match "Black Lion Specialized Hospital".
GENERIC_WORDS = [
    "hospital", "hopital", "clinic", "clinique", "health", "centre", "center", "medical", "medicare",
    "specialized", "specialised", "general", "referral", "the", "of", "and", "de", "du", "la", "le",
    "post", "dispensary", "st", "saint",
]
_GENERIC_RE = r"(^| )(" + "|".join(GENERIC_WORDS) + r")(?= |$)"


def normalized_name(c: Column) -> Column:
    """Lower case, letters and digits of any script only, generic words removed."""
    s = F.lower(F.trim(c))
    s = F.regexp_replace(s, r"[^\p{L}\p{N}]+", " ")
    s = F.regexp_replace(s, _GENERIC_RE, " ")
    s = F.regexp_replace(s, _GENERIC_RE, " ")  # second pass: adjacent generic words
    return F.trim(F.regexp_replace(s, r"\s+", " "))


def name_similarity(a: Column, b: Column) -> Column:
    """1 - normalised Levenshtein distance; 1.0 if either side has no distinctive name."""
    longest = F.greatest(F.length(a), F.length(b))
    return (F.when(a.isNull() | b.isNull() | (F.length(a) == 0) | (F.length(b) == 0), F.lit(1.0))
            .otherwise(1.0 - F.levenshtein(a, b) / longest))


def map_level(column: str, mapping: dict[str, str]) -> Column:
    """Category -> facility level (hospital / primary_care); NULL when out of scope."""
    if not mapping:
        return F.lit(None).cast("string")
    pairs = [x for k, v in sorted(mapping.items()) for x in (F.lit(k), F.lit(v))]
    return F.create_map(*pairs)[F.col(column)]
