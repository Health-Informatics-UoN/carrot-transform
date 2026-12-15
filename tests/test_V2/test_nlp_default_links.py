"""
Tests for the default fact_relationship links between note_nlp records and the
records derived from them, and the custom concepts Transform writes for them
(tools/nlp_links.py).
"""

import json
from pathlib import Path

import pytest

from carrottransform.tools.mappingrules import MappingRules
from carrottransform.tools.nlp_links import (
    DEFAULT_NOTE_NLP_DOMAIN_CONCEPT_ID as NLP_DOMAIN,
)
from carrottransform.tools.nlp_links import (
    DEFAULT_RELATIONSHIP_CONCEPT_ID as REL,
)
from carrottransform.tools.nlp_links import (
    DEFAULT_REVERSE_RELATIONSHIP_CONCEPT_ID as REV,
)
from carrottransform.tools.nlp_links import NlpLinkSettings
from carrottransform.tools.omopcdm import OmopCDM
from tests.test_V2.test_nlp_derived_records import (
    CONDITION_DOMAIN,
    CONFIG,
    DDL_54,
    DERIVED,
    DERIVED_REVERSE,
    DIAB_A,
    DIAB_B,
    MI,
    NOTE_NLP_DOMAIN,
    _read_tsv,
    _rules,
    _run,
)

CONDITION = 19  # the standard OMOP Condition domain concept


def _config(tmp_path: Path, **links) -> Path:
    """The shipped OMOP config with note_nlp_links replaced by `links`"""
    config = json.loads(CONFIG.read_text())
    config["note_nlp_links"] = links
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config))
    return path


def _links(out: Path) -> list[tuple[str, ...]]:
    return [tuple(r.values()) for r in _read_tsv(out / "fact_relationship.tsv")]


def _expected(out: Path, nlp_domain, domain, rel, rev) -> list[tuple[str, ...]]:
    """Both directions of each condition's link to its note_nlp record"""
    nlp_id = {
        (r["lexical_variant"], r["note_nlp_concept_id"]): r["note_nlp_id"]
        for r in _read_tsv(out / "note_nlp.tsv")
        if r["note_id"] == "1" and r["lexical_variant"] != "no MI"
    }
    condition_id = {
        r["condition_concept_id"]: r["condition_occurrence_id"]
        for r in _read_tsv(out / "condition_occurrence.tsv")
    }
    expected: list[tuple[str, ...]] = []
    for term, concept in (("MI", MI), ("diabetes", DIAB_A), ("diabetes", DIAB_B)):
        nlp, cond = nlp_id[(term, str(concept))], condition_id[str(concept)]
        expected += [
            (str(nlp_domain), nlp, str(domain), cond, str(rel)),
            (str(domain), cond, str(nlp_domain), nlp, str(rev)),
        ]
    return expected


def test_derived_records_are_linked_by_default(tmp_path):
    out = _run(tmp_path, _rules(fact_relationship=False))

    assert _links(out) == _expected(out, NLP_DOMAIN, CONDITION, REL, REV)


def test_default_custom_concepts_are_written(tmp_path):
    out = _run(tmp_path, _rules(fact_relationship=False))

    concepts = _read_tsv(out / "concept.tsv")
    assert [
        (c["concept_id"], c["concept_name"], c["vocabulary_id"]) for c in concepts
    ] == [
        (str(NLP_DOMAIN), "Note NLP", "Domain"),
        (str(REL), "Has NLP-derived record", "Relationship"),
        (str(REV), "NLP-derived from", "Relationship"),
    ]
    for concept in concepts:
        assert int(concept["concept_id"]) > 2_000_000_000
        assert concept["standard_concept"] == ""  # custom concepts aren't standard
        assert concept["domain_id"] == "Metadata"


def test_config_sets_the_link_concepts(tmp_path):
    config = _config(
        tmp_path,
        note_nlp_domain_concept_id=2_000_000_501,
        relationship_concept_id=2_000_000_502,
        reverse_relationship_concept_id=2_000_000_503,
        domain_concept_ids={"condition_occurrence": 2_000_000_519},
    )
    out = _run(tmp_path, _rules(fact_relationship=False), config)

    assert _links(out) == _expected(
        out, 2_000_000_501, 2_000_000_519, 2_000_000_502, 2_000_000_503
    )
    # Only the three link concepts are Transform's to write, not table domains
    assert [c["concept_id"] for c in _read_tsv(out / "concept.tsv")] == [
        "2000000501",
        "2000000502",
        "2000000503",
    ]


def test_config_can_turn_off_custom_concepts(tmp_path):
    config = _config(tmp_path, write_custom_concepts=False)
    out = _run(tmp_path, _rules(fact_relationship=False), config)

    assert len(_links(out)) == 6
    assert not (out / "concept.tsv").exists()


def test_config_can_turn_off_default_links(tmp_path):
    config = _config(tmp_path, enabled=False)
    out = _run(tmp_path, _rules(fact_relationship=False), config)

    assert len(_read_tsv(out / "condition_occurrence.tsv")) == 3
    assert not (out / "fact_relationship.tsv").exists()
    assert not (out / "concept.tsv").exists()


def test_rules_link_is_used_instead_of_the_defaults(tmp_path):
    # e.g. concepts set in Carrot Mapper's NLP settings: already in the
    # vocabulary, so no concept rows are written for them
    out = _run(tmp_path, _rules(fact_relationship=True))

    assert _links(out) == _expected(
        out, NOTE_NLP_DOMAIN, CONDITION_DOMAIN, DERIVED, DERIVED_REVERSE
    )
    assert not (out / "concept.tsv").exists()


def test_rules_link_still_applies_when_default_links_are_off(tmp_path):
    config = _config(tmp_path, enabled=False)
    out = _run(tmp_path, _rules(fact_relationship=True), config)

    assert len(_links(out)) == 6


def _parse(rules: dict, tmp_path: Path, config: Path = CONFIG) -> MappingRules:
    path = tmp_path / "r.json"
    path.write_text(json.dumps(rules))
    return MappingRules(path, OmopCDM(DDL_54, config))


def test_rules_link_without_domain_uses_the_tables_domain(tmp_path):
    rules = _rules()
    del rules["cdm"]["condition_occurrence"]["nlp.csv"]["derived_from"][
        "fact_relationship"
    ]["domain_concept_id"]

    parsed = _parse(rules, tmp_path)
    link = parsed.v2_mappings["condition_occurrence"]["nlp.csv"].derived_from
    assert link.fact_relationship.domain_concept_id == CONDITION
    assert link.fact_relationship.relationship_concept_id == DERIVED


def test_config_domains_add_to_the_standard_ones():
    settings = NlpLinkSettings.from_config({"domain_concept_ids": {"episode": 32527}})
    assert settings.domain_concept_ids["condition_occurrence"] == CONDITION
    assert settings.domain_concept_ids["episode"] == 32527


def test_table_without_a_domain_is_not_linked(tmp_path, caplog):
    # A derived table with no domain in the config (e.g. episode)
    rules = _rules(fact_relationship=False)
    rules["cdm"]["episode"] = rules["cdm"].pop("condition_occurrence")
    parsed = _parse(rules, tmp_path)

    assert (
        parsed.v2_mappings["episode"]["nlp.csv"].derived_from.fact_relationship is None
    )
    assert not parsed.uses_fact_relationship
    assert "No domain concept for episode" in caplog.text


def test_unknown_config_keys_are_rejected():
    with pytest.raises(ValueError, match="note_nlp_links"):
        NlpLinkSettings.from_config({"enable": False})
