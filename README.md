
<p align="center">
  <a href="https://carrot.ac.uk/" target="_blank">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Health-Informatics-UoN/carrot-transform/refs/heads/main/images/logo-dark.png">
    <img alt="Carrot Logo" src="https://raw.githubusercontent.com/Health-Informatics-UoN/carrot-transform/refs/heads/main/images/logo-primary.png" width="280"/>
  </picture>
  </a>
</p>


<p align="center">

<a href="https://github.com/Health-Informatics-UoN/carrot-transform/releases">
  <img src="https://img.shields.io/github/v/release/Health-Informatics-UoN/carrot-transform" alt="Release">
</a>
<a href="https://opensource.org/license/mit">
  <img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="License">
</a>
</p>


<div align="center">
  <strong>
  <h2>Streamlined Data Transformation to OMOP</h2><br />
<a href="https://carrot.ac.uk/">Carrot Transform</a> automates data transformation processes and facilitates the standardisation of datasets to the OMOP vocabulary, simplifying the integration of diverse data sources.
  <br />
  </strong>
</div>

<p align="center">
  <br />
  <a href="https://carrot.ac.uk/transform" rel="dofollow"><strong>Explore the docs »</strong></a>
  <br />
<br />  

<a href="https://carrot.ac.uk/">Carrot Mapper</a> is a webapp which allows the user to use the metadata (as output by [WhiteRabbit](https://github.com/OHDSI/WhiteRabbit)) from a dataset to produce mapping rules to the OMOP standard, in the JSON format. These can be ingested by [Carrot Transform](https://carrot.ac.uk/transform/quickstart) to perform the mapping of the contents of the dataset to OMOP.

Carrot Transform transforms input data into tab separated variable files of standard OMOP tables, with  concepts mapped according to the provided rules (generated from Carrot Mapper).

## Quick Start

To have the project up and running, please follow the [Quick Start Guide](https://carrot.ac.uk/transform/quickstart).

If you need to perform development, [there's a brief guide here](https://carrot.ac.uk/transform/development) to get the tool up and running.

## V2 & Note / NLP Support

Mapper V2 rules are executed with the `run v2` subcommand:

```bash
uv run carrot-transform run v2 \
  --rules-file /path/to/rules_v2.json \
  --inputs /path/to/input_csvs \
  --output /path/to/output_dir \
  --person person_table_name
```

- `--person` must be the person table or file name **without** a path or `.csv` extension (e.g. `patients`, not `patients.csv`).
- **OMOP CDM v5.4**: `--omop-ddl-file` defaults to `@carrot/config/OMOPCDM_postgresql_5.3_ddl.sql`. If your rules target OMOP CDM v5.4 (e.g. `note_event_id` and `note_event_field_concept_id` on `note`), pass `--omop-ddl-file @carrot/config/OMOPCDM_postgresql_5.4_ddl.sql`.
- **Vocabulary lookup (`--vocabulary` / `VOCABULARY`)**: Required when V2 rules use `code_lookup` (e.g. mapping SNOMED CT or other ontology codes in `note_nlp` to OMOP concepts and derived domain tables). Pass either:
  - a folder of vocabulary files downloaded from Athena containing `CONCEPT.csv` and `CONCEPT_RELATIONSHIP.csv` (`.csv`, `.tsv`, or `.txt`, tab- or comma-separated), or
  - a SQLAlchemy database URL whose `concept` and `concept_relationship` tables hold the vocabulary.
- **TSV quoting**: Output `.tsv` values containing tabs, line breaks, or double quotes (such as multiline `note_text`) are CSV-quoted, so downstream loaders should read them with CSV-style quoting and a tab delimiter (e.g. PostgreSQL `COPY ... (FORMAT csv, DELIMITER E'\t')`).

For the full V2 Note/NLP rules specification (including `record_key`, `references`, `derived_from`, `value_mappings`, `code_lookup`, and `fact_relationship`), see the [Note and NLP Rules documentation](https://carrot.ac.uk/transform/rules_v2_notes_nlp).

## Formatting and Linting

This project is using [ruff](https://docs.astral.sh/ruff/) to check formatting and linting. 
The only dependency is the [`uv` command line tool.](https://docs.astral.sh/uv/)
The `.vscode/tasks.json` file contains a task to run this tool for the currently open file. 
The commands can be run on thier own (in the root folder) like this ...

```bash
# reformat all the files in `./`
λ uv run ruff format .

# run linting checks all the files in `./` 
λ uv run ruff check .

# check and fix all the files in `./`
λ uv run ruff check --fix .

# check and fix all the files in `./` but do so so more eggrsively
λ uv run ruff check --fix --unsafe-fixes .
```

## SQLAlchemy Workflow

Carrot-Transform can read input tables from [SQLAlchemy](https://www.sqlalchemy.org/).
This is experimental, and requires [specifying a connection-string](https://docs.sqlalchemy.org/en/20/tutorial/engine.html) as `--inputs` instead of an input directory.
The `--person` parameter and carrot-mapper workflow should still be used, as if working with `.csv` files, while carrot-transform reads from an SQLAlchemy database.

1. Extract/export some rows from the various tables
    - something like `SELECT column_name(s) FROM patients LIMIT 1000;` is written to `patients.csv`
2. the usual [scan reports](https://carrot.ac.uk/mapper/user_guide/projects_datasets_scanreports) are performed on these subsets
3. [when carrot-transform is invoked](https://carrot.ac.uk/transform/quickstart), pass a database connection string to `--inputs` instead of a folder path
    - the `--person` parameter should be the person table name without any path or `.csv` extension (e.g. `patients`)
    - the `--rules-file` parameter needs to refer to a file on disk as usual
4. carrot-transform will write data to `--output` and otherwise operate as normal
    - On `run v1` / `mapstream`, the following parameters have undefined behaviour with this functionality:
      - `--use-input-person-ids`
      - `--last-used-ids-file`

## Release Procedure 

To release a new version of `carrot-transform` [follow the steps outlined on the documentation website.](https://carrot.ac.uk/transform/development#release) 

## License

This repository's source code is available under the [MIT license](LICENSE).
