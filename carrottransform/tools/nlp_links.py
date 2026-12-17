"""
Links between note_nlp records and the domain records derived from them (e.g. a
condition_occurrence derived from an NLP term), written to fact_relationship.

Carrot Transform links every derived record to its note_nlp record by default.
OMOP has no standard concepts for the note_nlp side of these links, so the
defaults are custom concepts (concept_id above 2,000,000,000, the range OMOP
reserves for local use), which Transform also writes to the concept table so
the links can be resolved. Everything is configurable through the
`note_nlp_links` key of the OMOP config file (--omop-config-file):

    "note_nlp_links": {
        "enabled": true,
        "note_nlp_domain_concept_id": 2100000001,
        "relationship_concept_id": 2100000002,
        "reverse_relationship_concept_id": 2100000003,
        "write_custom_concepts": true,
        "domain_concept_ids": {"condition_occurrence": 19, ...}
    }

Keys left out keep their defaults. A `fact_relationship` given in the rules
(e.g. exported from Carrot Mapper's NLP settings) is used instead of these
defaults for its block.
"""

from dataclasses import dataclass, field
from typing import Any

from carrottransform.tools.logger import logger_setup

logger = logger_setup()

CONFIG_KEY = "note_nlp_links"

# OMOP reserves concept ids above this for local (custom) concepts
CUSTOM_CONCEPT_ID_MIN = 2_000_000_000

# Standard OMOP Domain concepts of the tables records can be derived into
DEFAULT_DOMAIN_CONCEPT_IDS: dict[str, int] = {
    "visit_occurrence": 8,
    "procedure_occurrence": 10,
    "drug_exposure": 13,
    "device_exposure": 17,
    "condition_occurrence": 19,
    "measurement": 21,
    "observation": 27,
    "specimen": 36,
}

DEFAULT_NOTE_NLP_DOMAIN_CONCEPT_ID = 2_100_000_001
DEFAULT_RELATIONSHIP_CONCEPT_ID = 2_100_000_002
DEFAULT_REVERSE_RELATIONSHIP_CONCEPT_ID = 2_100_000_003

# The concept table rows written for the custom concepts, by role:
# (concept_name, domain_id, vocabulary_id, concept_class_id, concept_code)
CUSTOM_CONCEPT_DETAILS = {
    "note_nlp_domain_concept_id": (
        "Note NLP",
        "Metadata",
        "Domain",
        "Domain",
        "Note NLP",
    ),
    "relationship_concept_id": (
        "Has NLP-derived record",
        "Metadata",
        "Relationship",
        "Relationship",
        "Has NLP-derived record",
    ),
    "reverse_relationship_concept_id": (
        "NLP-derived from",
        "Metadata",
        "Relationship",
        "Relationship",
        "NLP-derived from",
    ),
}
CUSTOM_CONCEPT_VALID_START = "1970-01-01"
CUSTOM_CONCEPT_VALID_END = "2099-12-31"


@dataclass
class NlpLinkSettings:
    """How derived records are linked to their note_nlp records by default."""

    enabled: bool = True
    note_nlp_domain_concept_id: int = DEFAULT_NOTE_NLP_DOMAIN_CONCEPT_ID
    relationship_concept_id: int = DEFAULT_RELATIONSHIP_CONCEPT_ID
    reverse_relationship_concept_id: int = DEFAULT_REVERSE_RELATIONSHIP_CONCEPT_ID
    write_custom_concepts: bool = True
    domain_concept_ids: dict[str, int] = field(
        default_factory=lambda: dict(DEFAULT_DOMAIN_CONCEPT_IDS)
    )

    @classmethod
    def from_config(cls, config: dict[str, Any] | None) -> "NlpLinkSettings":
        """Settings from the config's `note_nlp_links`, defaults for the rest."""
        settings = cls()
        if not config:
            return settings
        unknown = set(config) - {
            "enabled",
            "note_nlp_domain_concept_id",
            "relationship_concept_id",
            "reverse_relationship_concept_id",
            "write_custom_concepts",
            "domain_concept_ids",
        }
        if unknown:
            raise ValueError(
                f"Unknown keys in {CONFIG_KEY} of the OMOP config: {sorted(unknown)}"
            )
        if "enabled" in config:
            settings.enabled = bool(config["enabled"])
        if "write_custom_concepts" in config:
            settings.write_custom_concepts = bool(config["write_custom_concepts"])
        for name in (
            "note_nlp_domain_concept_id",
            "relationship_concept_id",
            "reverse_relationship_concept_id",
        ):
            if name in config:
                setattr(settings, name, int(config[name]))
        # Tables given here are added to (or replace) the standard domains
        for table, concept_id in config.get("domain_concept_ids", {}).items():
            settings.domain_concept_ids[table] = int(concept_id)
        return settings

    def custom_concept_rows(
        self, used_concept_ids: set[int], columns: list[str]
    ) -> list[list[str]]:
        """
        Concept table rows for this config's custom concepts (ids above
        2,000,000,000) that the written links use, in the given column order.
        Concepts given by the rules instead aren't written: they're expected
        to be in the vocabulary already.
        """
        if not self.write_custom_concepts:
            return []
        rows = []
        for role, details in CUSTOM_CONCEPT_DETAILS.items():
            concept_id = getattr(self, role)
            if concept_id < CUSTOM_CONCEPT_ID_MIN or concept_id not in used_concept_ids:
                continue
            name, domain_id, vocabulary_id, concept_class_id, code = details
            values = {
                "concept_id": str(concept_id),
                "concept_name": name,
                "domain_id": domain_id,
                "vocabulary_id": vocabulary_id,
                "concept_class_id": concept_class_id,
                # Custom concepts are never standard (OMOP convention)
                "standard_concept": "",
                "concept_code": code,
                "valid_start_date": CUSTOM_CONCEPT_VALID_START,
                "valid_end_date": CUSTOM_CONCEPT_VALID_END,
                "invalid_reason": "",
            }
            rows.append([values.get(column, "") for column in columns])
        return rows
