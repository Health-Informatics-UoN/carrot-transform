"""
note_nlp fields Carrot Mapper fills from the table's settings rather than
copying one column: term_exists from the exclusions (`exclusion_flags`) and
term_modifiers from several columns (`joined_mappings`). Also that a note's text
reaches the output exactly as written, line breaks, tabs and quotes included.
"""

import csv
import io
import json
from pathlib import Path
from unittest import mock

import pytest

from carrottransform.tools import outputs, sources
from carrottransform.tools.mapping_types import ExclusionFlag, join_columns
from carrottransform.tools.orchestrator import V2ProcessingOrchestrator
from carrottransform.tools.record_builder import RecordBuilderFactory

CONFIG = Path("carrottransform/config/config.json")
DDL_54 = Path("carrottransform/config/OMOPCDM_postgresql_5.4_ddl.sql")
MI = 4329847

NOTE_TEXT = 'Seen today.\r\nPlan:\tECG; "chest pain" resolved.\nReview in 2 weeks.'


def _write_csv(path: Path, rows: list[list[str]]):
    with path.open("w", newline="") as f:
        csv.writer(f).writerows(rows)


def _read_tsv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def _rules(exclude_values: dict) -> dict:
    person = {"source_field": "patient_id", "dest_field": "person_id"}
    return {
        "metadata": {"date_created": "2026-12-11T00:00:00+00:00", "dataset": "nlp"},
        "cdm": {
            "person": {
                "person.csv": {
                    "person_id_mapping": person,
                    "date_mapping": {
                        "source_field": "birth_date",
                        "dest_field": ["birth_datetime"],
                    },
                    "concept_mappings": {
                        "sex": {
                            "F": {"gender_concept_id": [8532]},
                            "original_value": [],
                        }
                    },
                }
            },
            "note": {
                "notes.csv": {
                    "person_id_mapping": person,
                    "date_mapping": {
                        "source_field": "note_date",
                        "dest_field": ["note_datetime"],
                    },
                    "record_key": {"source_field": "note_ref"},
                    "field_mappings": {"note_text": "text", "note_title": "title"},
                }
            },
            "note_nlp": {
                "nlp.csv": {
                    "date_mapping": {
                        "source_field": "run_date",
                        "dest_field": ["nlp_datetime"],
                    },
                    "references": {
                        "note_id": {"table": "note", "source_field": "note_ref"}
                    },
                    "field_mappings": {"lexical_variant": "term"},
                    "joined_mappings": {
                        "term_modifiers": ["negation", "experiencer", "missing_column"]
                    },
                    "exclusion_flags": {
                        "term_exists": {
                            "exclude_values": exclude_values,
                            "included": "Y",
                            "excluded": "N",
                        }
                    },
                    "concept_mappings": {
                        "term": {
                            term: {"note_nlp_concept_id": [MI]}
                            for term in ("MI", "no MI", "heart attack", "MI?")
                        }
                        | {"original_value": []}
                    },
                }
            },
            "condition_occurrence": {
                "nlp.csv": {
                    "person_id_mapping": person,
                    "date_mapping": {
                        "source_field": "note_date",
                        "dest_field": ["condition_start_datetime"],
                    },
                    "derived_from": {
                        "table": "note_nlp",
                        "exclude_values": exclude_values,
                    },
                    "concept_mappings": {
                        "term": {
                            term: {"condition_concept_id": [MI]}
                            for term in ("MI", "no MI", "heart attack", "MI?")
                        }
                        | {"original_value": []}
                    },
                }
            },
        },
    }


def _run(tmp_path: Path, rules: dict) -> Path:
    input_dir, output_dir = tmp_path / "input", tmp_path / "output"
    input_dir.mkdir()
    _write_csv(
        input_dir / "person.csv",
        [["patient_id", "birth_date", "sex"], ["p1", "1970-01-01", "F"]],
    )
    _write_csv(
        input_dir / "notes.csv",
        [
            ["note_ref", "patient_id", "note_date", "title", "text"],
            ["N-1", "p1", "2025-01-10", "Clinic\tletter", NOTE_TEXT],
        ],
    )
    _write_csv(
        input_dir / "nlp.csv",
        [
            ["note_ref", "patient_id", "note_date", "run_date", "term"]
            + ["negation", "experiencer"],
            ["N-1", "p1", "2025-01-10", "2025-01-11", "MI", "false", "patient"],
            ["N-1", "p1", "2025-01-10", "2025-01-11", "no MI", " TRUE ", "patient"],
            ["N-1", "p1", "2025-01-10", "2025-01-11", "heart attack", "", "Family"],
            ["N-1", "p1", "2025-01-10", "2025-01-11", "MI?", "false", ""],
        ],
    )
    rules_file = tmp_path / "rules.json"
    rules_file.write_text(json.dumps(rules))

    RecordBuilderFactory.clear_person_cache()
    o = outputs.csv_output_target(output_dir)
    s = sources.csv_source_object(input_dir, sep=",")
    result = V2ProcessingOrchestrator(
        rules_file=rules_file,
        output=o,
        inputs=s,
        person="person",
        write_mode="w",
        omop_ddl_file=DDL_54,
        omop_config_file=CONFIG,
    ).execute_processing()
    s.close()
    o.close()
    assert result.success
    return output_dir


EXCLUSIONS = {"negation": ["true"], "experiencer": ["family"]}


@pytest.fixture
def out(tmp_path):
    return _run(tmp_path, _rules(EXCLUSIONS))


def test_term_exists_follows_the_exclusions(out):
    nlp = _read_tsv(out / "note_nlp.tsv")
    assert [(r["lexical_variant"], r["term_exists"]) for r in nlp] == [
        ("MI", "Y"),
        ("no MI", "N"),  # negated, matched trimmed and case-insensitively
        ("heart attack", "N"),  # about a relative
        ("MI?", "Y"),
    ]


def test_terms_flagged_n_give_no_derived_records(out):
    flagged = {
        r["lexical_variant"]: r["term_exists"] for r in _read_tsv(out / "note_nlp.tsv")
    }
    conditions = _read_tsv(out / "condition_occurrence.tsv")
    # Exactly the terms flagged Y are the patient's conditions
    assert len(conditions) == sum(flag == "Y" for flag in flagged.values())


def test_without_exclusions_every_term_exists(tmp_path):
    out = _run(tmp_path, _rules({}))
    nlp = _read_tsv(out / "note_nlp.tsv")
    assert {r["term_exists"] for r in nlp} == {"Y"}


def test_term_modifiers_join_the_columns(out):
    nlp = _read_tsv(out / "note_nlp.tsv")
    assert [r["term_modifiers"] for r in nlp] == [
        "negation=false, experiencer=patient",
        "negation=TRUE, experiencer=patient",
        "experiencer=Family",  # empty values and missing columns are left out
        "negation=false",
    ]


def test_note_text_is_kept_exactly(out):
    notes = _read_tsv(out / "note.tsv")
    assert len(notes) == 1
    assert notes[0]["note_text"] == NOTE_TEXT
    assert notes[0]["note_title"] == "Clinic\tletter"


def test_tsv_lines_quote_only_values_that_need_it():
    # Unchanged for values without tabs, line breaks or quotes
    assert outputs.tsv_line(["1", "2025-01-10", "MI", ""]) == "1\t2025-01-10\tMI\t\n"
    line = outputs.tsv_line(["1", 'a\tb\r\nc "d"'])
    assert line == '1\t"a\tb\r\nc ""d"""\n'
    assert next(csv.reader(io.StringIO(line, newline=""), delimiter="\t")) == [
        "1",
        'a\tb\r\nc "d"',
    ]


def test_s3_sources_keep_line_breaks_in_values(monkeypatch):
    data = 'id,text\r\n1,"line one\r\nline two"\r\n'.encode("utf-8")
    bucket = mock.MagicMock()
    bucket.Object.return_value.get.return_value = {"Body": io.BytesIO(data)}
    resource = mock.MagicMock()
    resource.return_value.Bucket.return_value = bucket
    monkeypatch.setattr(sources.boto3, "resource", resource)

    rows = list(sources.s3_source_object("s3://bucket/folder/", sep=",").open("t"))
    assert rows == [["id", "text"], ["1", "line one\r\nline two"]]


def test_exclusion_flag_and_joined_columns_helpers():
    value_of = {"neg": " Yes ", "who": None}.get
    flag = ExclusionFlag(exclude_values={"neg": ["yes"]}, included="Y", excluded="N")
    assert flag.value_for(value_of) == "N"
    assert flag.value_for({"neg": "no"}.get) == "Y"
    assert join_columns(["neg", "who", "other"], value_of) == "neg=Yes"


def test_nlp_datetime_and_derived_date_are_both_normalised(tmp_path):
    """A note_nlp file has two date columns (nlp_datetime and date_event); both
    must go through normalise_to8601 like any other date column."""
    input_dir, output_dir = tmp_path / "input", tmp_path / "output"
    input_dir.mkdir()
    _write_csv(
        input_dir / "person.csv",
        [["patient_id", "birth_date", "sex"], ["p1", "01/01/1970", "F"]],
    )
    _write_csv(
        input_dir / "notes.csv",
        [
            ["note_ref", "patient_id", "note_date", "title", "text"],
            ["N-1", "p1", "10/01/2025", "Letter", "Seen today."],
        ],
    )
    _write_csv(
        input_dir / "nlp.csv",
        [
            ["note_ref", "patient_id", "note_date", "run_date", "term"]
            + ["negation", "experiencer"],
            ["N-1", "p1", "10/01/2025", "11/01/2025", "MI", "false", "patient"],
            ["N-1", "p1", "10/01/2025", "not-a-date", "MI", "false", "patient"],
        ],
    )
    rules_file = tmp_path / "rules.json"
    rules_file.write_text(json.dumps(_rules(EXCLUSIONS)))

    RecordBuilderFactory.clear_person_cache()
    o = outputs.csv_output_target(output_dir)
    s = sources.csv_source_object(input_dir, sep=",")
    result = V2ProcessingOrchestrator(
        rules_file=rules_file,
        output=o,
        inputs=s,
        person="person",
        write_mode="w",
        omop_ddl_file=DDL_54,
        omop_config_file=CONFIG,
    ).execute_processing()
    s.close()
    o.close()
    assert result.success

    nlp = _read_tsv(output_dir / "note_nlp.tsv")
    assert len(nlp) == 1
    assert nlp[0]["nlp_date"] == "2025-01-11"
    assert nlp[0]["nlp_datetime"] == "2025-01-11 00:00:00"

    conditions = _read_tsv(output_dir / "condition_occurrence.tsv")
    assert len(conditions) == 1
    assert conditions[0]["condition_start_date"] == "2025-01-10"
    assert conditions[0]["condition_start_datetime"] == "2025-01-10 00:00:00"
