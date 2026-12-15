import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import carrottransform.tools as tools
from carrottransform.tools.logger import logger_setup
from carrottransform.tools.mapping_types import (
    ConceptMapping,
    DateMapping,
    DerivedFrom,
    ExclusionFlag,
    FactRelationshipLink,
    PersonIdMapping,
    RecordKey,
    Reference,
    V2TableMapping,
    ValueMapping,
)
from carrottransform.tools.nlp_links import CONFIG_KEY, NlpLinkSettings
from carrottransform.tools.omopcdm import OmopCDM

logger = logger_setup()


class MappingRules:
    """
    self.rules_data stores the mapping rules as untransformed json, as each input file is processed rules are reorganised
    as a file-specific dictionary allowing rules to be "looked-up" depending on data content
    """

    def __init__(
        self,
        rulesfilepath: Path,
        omopcdm: OmopCDM,
        prepare: Callable[[dict], dict] | None = None,
    ):
        ## just loads the json directly
        self.rules_data = tools.load_json(Path(rulesfilepath))
        # e.g. expanding code_lookup (tools/code_lookup.py) before parsing
        if prepare is not None:
            self.rules_data = prepare(self.rules_data)
        self.omopcdm = omopcdm
        # Default fact_relationship links for records derived from note_nlp
        self.nlp_links = NlpLinkSettings.from_config(omopcdm.get_columns(CONFIG_KEY))

        # Detect format version and parse accordingly
        self.is_v2_format = self._is_v2_format()
        if self.is_v2_format:
            logger.info("Detected v2.json format, using direct v2 parser...")
            self.v2_mappings = self._parse_v2_format()
        else:
            logger.info("Detected v1.json format, using legacy parser...")

        self.parsed_rules: dict[str, dict[str, Any]] = {}
        self.outfile_names: dict[str, list[str]] = {}

        self.dataset_name = self.get_dsname_from_rules()

    def _is_v2_format(self) -> bool:
        """
        Detect if the rules file is in v2 format by checking for characteristic v2 structures
        """
        # Check if any table has the v2 structure (source_table -> mapping_types)
        for table_name, table_data in self.rules_data["cdm"].items():
            if isinstance(table_data, dict):
                for key, value in table_data.items():
                    # v2 format has CSV filenames as keys, with mapping types as values
                    if isinstance(value, dict) and all(
                        mapping_type in value
                        for mapping_type in [
                            "person_id_mapping",
                            "date_mapping",
                            "concept_mappings",
                        ]
                    ):
                        return True
        return False

    def _parse_v2_format(self) -> dict[str, dict[str, V2TableMapping]]:
        """
        Parse v2 format into clean data structures
        Returns: dict[table_name, dict[source_table, V2TableMapping]]
        """
        v2_mappings: dict[str, dict[str, V2TableMapping]] = {}

        for table_name, table_data in self.rules_data["cdm"].items():
            v2_mappings[table_name] = {}

            for source_table, mappings in table_data.items():
                # Parse person_id_mapping
                person_id_mapping = None
                if "person_id_mapping" in mappings:
                    pid_data = mappings["person_id_mapping"]
                    person_id_mapping = PersonIdMapping(
                        source_field=pid_data["source_field"],
                        dest_field=pid_data["dest_field"],
                    )

                # Parse date_mapping
                date_mapping = None
                if "date_mapping" in mappings:
                    date_data = mappings["date_mapping"]
                    date_mapping = DateMapping(
                        source_field=date_data["source_field"],
                        dest_fields=date_data["dest_field"],
                    )

                # Parse concept_mappings
                concept_mappings = {}
                if "concept_mappings" in mappings:
                    for source_field, field_mappings in mappings[
                        "concept_mappings"
                    ].items():
                        original_value_fields = field_mappings.get("original_value", [])
                        value_mappings = {}

                        for source_value, dest_mappings in field_mappings.items():
                            if source_value != "original_value":
                                value_mappings[source_value] = dest_mappings

                        concept_mappings[source_field] = ConceptMapping(
                            source_field=source_field,
                            value_mappings=value_mappings,
                            original_value_fields=original_value_fields,
                        )

                # Record-level extensions, see https://carrot.ac.uk/transform/rules_v2_notes_nlp
                record_key = None
                if "record_key" in mappings:
                    record_key = RecordKey(
                        source_field=mappings["record_key"]["source_field"]
                    )
                references = {
                    dest_field: Reference(
                        table=ref["table"], source_field=ref["source_field"]
                    )
                    for dest_field, ref in mappings.get("references", {}).items()
                }

                derived_from = None
                if "derived_from" in mappings:
                    derived = mappings["derived_from"]
                    link = derived.get("fact_relationship")
                    derived_from = DerivedFrom(
                        table=derived["table"],
                        exclude_values={
                            source_field: [str(v) for v in values]
                            for source_field, values in derived.get(
                                "exclude_values", {}
                            ).items()
                        },
                        fact_relationship=self._fact_relationship_link(
                            table_name, source_table, derived["table"], link
                        ),
                    )

                v2_mappings[table_name][source_table] = V2TableMapping(
                    source_table=source_table,
                    person_id_mapping=person_id_mapping,
                    date_mapping=date_mapping,
                    concept_mappings=concept_mappings,
                    field_mappings=dict(mappings.get("field_mappings", {})),
                    constant_mappings=dict(mappings.get("constant_mappings", {})),
                    record_key=record_key,
                    references=references,
                    derived_from=derived_from,
                    value_mappings={
                        dest_field: ValueMapping(
                            source_field=lookup["source_field"],
                            values={
                                str(value): int(concept_id)
                                for value, concept_id in lookup["values"].items()
                            },
                        )
                        for dest_field, lookup in mappings.get(
                            "value_mappings", {}
                        ).items()
                    },
                    joined_mappings={
                        dest_field: [str(column) for column in columns]
                        for dest_field, columns in mappings.get(
                            "joined_mappings", {}
                        ).items()
                    },
                    exclusion_flags={
                        dest_field: ExclusionFlag(
                            exclude_values={
                                source_field: [str(v) for v in values]
                                for source_field, values in flag.get(
                                    "exclude_values", {}
                                ).items()
                            },
                            included=str(flag["included"]),
                            excluded=str(flag["excluded"]),
                        )
                        for dest_field, flag in mappings.get(
                            "exclusion_flags", {}
                        ).items()
                    },
                )

        self._check_references(v2_mappings)
        self._check_derived_from(v2_mappings)

        return v2_mappings

    def _fact_relationship_link(
        self,
        table: str,
        source_table: str,
        derived_from_table: str,
        link: dict[str, Any] | None,
    ) -> FactRelationshipLink | None:
        """
        How records of `table` derived from `derived_from_table` are linked in
        fact_relationship: as the rules' `fact_relationship` says, or for
        records derived from note_nlp, by the default link (see nlp_links.py).
        A domain_concept_id left out of the rules is the table's domain.
        """
        settings = self.nlp_links
        if link is None and (derived_from_table != "note_nlp" or not settings.enabled):
            return None

        link = link or {}
        domain = link.get("domain_concept_id")
        if domain is None:
            domain = settings.domain_concept_ids.get(table)
        if domain is None:
            logger.warning(
                f"No domain concept for {table} (add it to "
                f"note_nlp_links.domain_concept_ids in the OMOP config); records "
                f"derived from {source_table} won't be linked in fact_relationship"
            )
            return None

        def concept(key: str, default: int) -> int:
            value = link.get(key)
            return default if value is None else int(value)

        return FactRelationshipLink(
            domain_concept_id=int(domain),
            source_domain_concept_id=concept(
                "source_domain_concept_id", settings.note_nlp_domain_concept_id
            ),
            relationship_concept_id=concept(
                "relationship_concept_id", settings.relationship_concept_id
            ),
            reverse_relationship_concept_id=concept(
                "reverse_relationship_concept_id",
                settings.reverse_relationship_concept_id,
            ),
        )

    def fact_relationship_concept_ids(self) -> set[int]:
        """Every concept id used by the fact_relationship links of the rules"""
        ids: set[int] = set()
        for mappings in self.v2_mappings.values():
            for mapping in mappings.values():
                link = mapping.derived_from and mapping.derived_from.fact_relationship
                if link:
                    ids.update(
                        (
                            link.domain_concept_id,
                            link.source_domain_concept_id,
                            link.relationship_concept_id,
                            link.reverse_relationship_concept_id,
                        )
                    )
        return ids

    def dump_parsed_rules(self):
        return json.dumps(self.parsed_rules, indent=2)

    def get_dsname_from_rules(self):
        dsname = "Unknown"

        if "metadata" in self.rules_data:
            if "dataset" in self.rules_data["metadata"]:
                dsname = self.rules_data["metadata"]["dataset"]

        return dsname

    def get_dataset_name(self):
        return self.dataset_name

    def get_all_outfile_names(self):
        if self.is_v2_format:
            return list(self.v2_mappings.keys())
        else:
            return list(self.rules_data["cdm"])

    def get_all_infile_names(self):
        if self.is_v2_format:
            return self._get_all_infile_names_v2()
        else:
            return self._get_all_infile_names_v1()

    def _get_all_infile_names_v2(self) -> list[str]:
        """
        Get all input file names from v2 format.

        Files whose blocks register `record_key`s for a table come before files
        whose blocks reference that table, so the keys exist when looked up.
        """
        file_list = []
        for table_mappings in self.v2_mappings.values():
            for source_table in table_mappings.keys():
                if source_table not in file_list:
                    file_list.append(source_table)

        keyed_tables = {
            file: {
                table
                for table, mappings in self.v2_mappings.items()
                if file in mappings and mappings[file].record_key
            }
            for file in file_list
        }
        referenced_tables = {
            file: {
                ref.table
                for mappings in self.v2_mappings.values()
                if file in mappings
                for ref in mappings[file].references.values()
            }
            for file in file_list
        }

        # Stable topological sort: repeatedly take the first file whose
        # referenced tables are keyed only by files already placed (or itself).
        ordered: list[str] = []
        remaining = list(file_list)
        while remaining:
            for file in remaining:
                pending = {
                    table
                    for other in remaining
                    if other != file
                    for table in keyed_tables[other]
                }
                if not referenced_tables[file] & pending:
                    break
            else:
                file = remaining[0]  # cycle between files: keep original order
                logger.warning(
                    f"Circular references between source files {remaining}; "
                    "some references may not resolve"
                )
            ordered.append(file)
            remaining.remove(file)
        return ordered

    def get_target_order(self, targets) -> list[str]:
        """
        Order the target tables one source row is written to, so tables whose
        records register keys come before tables referencing them, and tables
        records are derived from come before the tables derived from them
        (e.g. note, then note_nlp, then condition_occurrence).
        """
        depends_on: dict[str, set[str]] = {}
        for table, mappings in self.v2_mappings.items():
            for mapping in mappings.values():
                deps = depends_on.setdefault(table, set())
                deps.update(ref.table for ref in mapping.references.values())
                if mapping.derived_from:
                    deps.add(mapping.derived_from.table)

        ordered: list[str] = []
        remaining = sorted(targets)
        while remaining:
            ready = [
                table
                for table in remaining
                if not (depends_on.get(table, set()) - {table}) & set(remaining)
            ]
            table = ready[0] if ready else remaining[0]  # cycle: keep name order
            ordered.append(table)
            remaining.remove(table)
        return ordered

    @property
    def uses_fact_relationship(self) -> bool:
        """True if any block links derived records in fact_relationship"""
        return any(
            mapping.derived_from and mapping.derived_from.fact_relationship
            for mappings in self.v2_mappings.values()
            for mapping in mappings.values()
        )

    @staticmethod
    def _check_derived_from(v2_mappings: dict[str, dict[str, V2TableMapping]]):
        """Records can only be derived from a table the same source table feeds"""
        for table, mappings in v2_mappings.items():
            for source_table, mapping in mappings.items():
                derived = mapping.derived_from
                if derived is None:
                    continue
                if derived.table == table:
                    raise ValueError(
                        f"{table} in {source_table} can't be derived from itself"
                    )
                if source_table not in v2_mappings.get(derived.table, {}):
                    raise ValueError(
                        f"{table} in {source_table} is derived from "
                        f"'{derived.table}', but {source_table} has no "
                        f"'{derived.table}' block"
                    )

    @staticmethod
    def _check_references(v2_mappings: dict[str, dict[str, V2TableMapping]]):
        """Every referenced table must have at least one block with a record_key"""
        keyed = {
            table
            for table, mappings in v2_mappings.items()
            if any(mapping.record_key for mapping in mappings.values())
        }
        for table, mappings in v2_mappings.items():
            for source_table, mapping in mappings.items():
                for dest_field, ref in mapping.references.items():
                    if ref.table not in keyed:
                        raise ValueError(
                            f"{table}.{dest_field} in {source_table} references "
                            f"table '{ref.table}', but no source table for "
                            f"'{ref.table}' defines a record_key"
                        )

    def _get_all_infile_names_v1(self) -> list[str]:
        """Get all input file names from v1 format (legacy method)"""
        file_list = []
        for outfilename, conditions in self.rules_data["cdm"].items():
            for outfield, source_field in conditions.items():
                for source_field_name, source_data in source_field.items():
                    if "source_table" in source_data:
                        if source_data["source_table"] not in file_list:
                            file_list.append(source_data["source_table"])
        return file_list

    def get_infile_data_fields(self, infilename: str):
        if self.is_v2_format:
            return self._get_infile_data_fields_v2(infilename)
        else:
            return self._get_infile_data_fields_v1(infilename)

    def _get_infile_data_fields_v2(self, infilename: str) -> dict[str, list[str]]:
        """Get data fields for a specific input file from v2 format"""
        data_fields_lists: dict[str, list[str]] = {}

        for table_name, table_mappings in self.v2_mappings.items():
            if infilename in table_mappings:
                mapping = table_mappings[infilename]
                data_fields_lists[table_name] = []

                # Add fields from concept mappings
                for source_field in mapping.concept_mappings.keys():
                    if source_field not in data_fields_lists[table_name]:
                        data_fields_lists[table_name].append(source_field)

        return data_fields_lists

    def _get_infile_data_fields_v1(self, infilename: str) -> dict[str, list[str]]:
        """Get data fields for a specific input file from v1 format (legacy method)"""
        data_fields_lists: dict[str, list[str]] = {}
        outfilenames, outdata = self.parse_rules_src_to_tgt(infilename)

        for outfilename in outfilenames:
            data_fields_lists[outfilename] = []

        for key, outfield_data in outdata.items():
            keydata = key.split("~")
            outfile = keydata[-1]
            for outfield_elem in outfield_data:
                for infield, outfields in outfield_elem.items():
                    for outfield in outfields:
                        outfielddata = outfield.split("~")
                        if self.omopcdm.is_omop_data_field(outfile, outfielddata[0]):
                            if infield not in data_fields_lists[outfile]:
                                data_fields_lists[outfile].append(infield)

        return data_fields_lists

    def get_infile_date_person_id(self, infilename: str):
        if self.is_v2_format:
            return self._get_infile_date_person_id_v2(infilename)
        else:
            return self._get_infile_date_person_id_v1(infilename)

    # TODO: combine this with _get_person_source_field_info_v2
    def _get_infile_date_person_id_v2(self, infilename: str) -> tuple[str, str]:
        """Get datetime and person_id source fields for v2 format"""
        datetime_source = ""
        person_id_source = ""

        for table_mappings in self.v2_mappings.values():
            if infilename in table_mappings:
                mapping = table_mappings[infilename]

                if mapping.date_mapping:
                    datetime_source = mapping.date_mapping.source_field

                if mapping.person_id_mapping:
                    person_id_source = mapping.person_id_mapping.source_field

                # If we found both, we can break
                if datetime_source and person_id_source:
                    break

        return datetime_source, person_id_source

    def get_infile_date_sources(self, infilename: str) -> list[str]:
        """All distinct date_mapping source fields used for an input file."""
        if not self.is_v2_format:
            datetime_source, _ = self._get_infile_date_person_id_v1(infilename)
            return [datetime_source] if datetime_source else []

        sources: list[str] = []
        for table_mappings in self.v2_mappings.values():
            mapping = table_mappings.get(infilename)
            if (
                mapping
                and mapping.date_mapping
                and mapping.date_mapping.source_field
                and mapping.date_mapping.source_field not in sources
            ):
                sources.append(mapping.date_mapping.source_field)
        return sources

    def _get_infile_date_person_id_v1(self, infilename: str) -> tuple[str, str]:
        """Get datetime and person_id source fields for v1 format (legacy method)"""
        outfilenames, outdata = self.parse_rules_src_to_tgt(infilename)
        datetime_source = ""
        person_id_source = ""

        for key, outfield_data in outdata.items():
            keydata = key.split("~")
            outfile = keydata[-1]
            for outfield_elem in outfield_data:
                for infield, outfield_list in outfield_elem.items():
                    logger.debug(
                        "{0}, {1}, {2}".format(outfile, infield, str(outfield_list))
                    )
                    for outfield in outfield_list:
                        if outfield.split("~")[
                            0
                        ] in self.omopcdm.get_omop_datetime_fields(outfile):
                            datetime_source = infield
                        if outfield.split("~")[
                            0
                        ] == self.omopcdm.get_omop_person_id_field(outfile):
                            person_id_source = infield

        return datetime_source, person_id_source

    def get_person_source_field_info(self, tgtfilename: str):
        if self.is_v2_format:
            return self._get_person_source_field_info_v2(tgtfilename)
        else:
            return self._get_person_source_field_info_v1(tgtfilename)

    def _get_person_source_field_info_v2(
        self, tgtfilename: str
    ) -> tuple[str | None, str | None]:
        """
        Get person source field info for v2 format,
        from the dest. table "Person" in the rules file.
        """
        birth_datetime_source = None
        person_id_source = None

        if tgtfilename in self.v2_mappings:
            for mapping in self.v2_mappings[tgtfilename].values():
                if mapping.date_mapping:
                    birth_datetime_source = mapping.date_mapping.source_field

                if mapping.person_id_mapping:
                    person_id_source = mapping.person_id_mapping.source_field

                # If we found both, we can break
                if birth_datetime_source and person_id_source:
                    break

        return birth_datetime_source, person_id_source

    def _get_person_source_field_info_v1(
        self, tgtfilename: str
    ) -> tuple[str | None, str | None]:
        """Get person source field info for v1 format (legacy method)"""
        birth_datetime_source = None
        person_id_source = None
        if tgtfilename in self.rules_data["cdm"]:
            source_rules_data = self.rules_data["cdm"][tgtfilename]
            ## this loops over all the fields in the person part of the rules, which will lead to overwriting of the source variables and unneccesary looping
            for rule_name, rule_fields in source_rules_data.items():
                if "birth_datetime" in rule_fields:
                    birth_datetime_source = rule_fields["birth_datetime"][
                        "source_field"
                    ]
                if "person_id" in rule_fields:
                    person_id_source = rule_fields["person_id"]["source_field"]

        return birth_datetime_source, person_id_source

    def parse_rules_src_to_tgt(self, infilename):
        """
        Parse rules to produce a map of source to target data for a given input file
        """
        ## creates a dict of dicts that has input files as keys, and infile~field~data~target as keys for the underlying keys, which contain a list of dicts of lists
        if infilename in self.outfile_names and infilename in self.parsed_rules:
            return self.outfile_names[infilename], self.parsed_rules[infilename]
        outfilenames = []
        outdata = {}

        for outfilename, rules_set in self.rules_data["cdm"].items():
            for datatype, rules in rules_set.items():
                key, data = self.process_rules(infilename, outfilename, rules)
                if key != "":
                    if key not in outdata:
                        outdata[key] = []
                        if key.split("~")[-1] == "person":
                            outdata[key].append(data)

                    if key.split("~")[-1] == "person":
                        # Find matching source field keys and merge their dictionaries
                        for source_field, value in data.items():
                            if source_field in outdata[key][0] and isinstance(
                                outdata[key][0][source_field], dict
                            ):
                                # Merge the dictionaries for this source field
                                outdata[key][0][source_field].update(value)
                            else:
                                # If no matching dict or new source field, just set it
                                outdata[key][0][source_field] = value
                            pass
                    else:
                        outdata[key].append(data)
                    if outfilename not in outfilenames:
                        outfilenames.append(outfilename)

        self.parsed_rules[infilename] = outdata
        self.outfile_names[infilename] = outfilenames
        return outfilenames, outdata

    def process_rules(self, infilename, outfilename, rules):
        """
        Process rules for an infile, outfile combination
        """
        data = {}

        ### used for mapping simple fields that are always mapped (e.g., dob)
        plain_key = ""
        term_value_key = ""  ### used for mapping terms (e.g., gender, race, ethnicity)

        ## iterate through the rules, looking for rules that apply to the input file.
        for outfield, source_info in rules.items():
            # Check if this rule applies to our input file
            if source_info["source_table"] == infilename:
                if "term_mapping" in source_info:
                    if type(source_info["term_mapping"]) is dict:
                        for inputvalue, term in source_info["term_mapping"].items():
                            if outfilename == "person":
                                term_value_key = infilename + "~person"
                                source_field = source_info["source_field"]
                                if source_field not in data:
                                    data[source_field] = {}
                                if str(inputvalue) not in data[source_field]:
                                    try:
                                        data[source_field][str(inputvalue)] = []
                                    except TypeError:
                                        ### need to convert data[source_field] to a dict
                                        ### like this: {'F': ['gender_concept_id~8532', 'gender_source_concept_id~8532', 'gender_source_value']}
                                        temp_data_list = data[source_field].copy()
                                        data[source_field] = {}
                                        data[source_field][str(inputvalue)] = (
                                            temp_data_list
                                        )

                                data[source_field][str(inputvalue)].append(
                                    outfield + "~" + str(term)
                                )
                            else:
                                term_value_key = (
                                    infilename
                                    + "~"
                                    + source_info["source_field"]
                                    + "~"
                                    + str(inputvalue)
                                    + "~"
                                    + outfilename
                                )
                                if source_info["source_field"] not in data:
                                    data[source_info["source_field"]] = []
                                data[source_info["source_field"]].append(
                                    outfield + "~" + str(term)
                                )
                    else:
                        plain_key = (
                            infilename
                            + "~"
                            + source_info["source_field"]
                            + "~"
                            + outfilename
                        )
                        if source_info["source_field"] not in data:
                            data[source_info["source_field"]] = []
                        data[source_info["source_field"]].append(
                            outfield + "~" + str(source_info["term_mapping"])
                        )
                else:
                    if source_info["source_field"] not in data:
                        data[source_info["source_field"]] = []
                    if type(data[source_info["source_field"]]) is dict:
                        data[source_info["source_field"]][str(inputvalue)].append(
                            outfield
                        )
                    else:
                        data[source_info["source_field"]].append(outfield)
        if term_value_key != "":
            return term_value_key, data

        return plain_key, data
