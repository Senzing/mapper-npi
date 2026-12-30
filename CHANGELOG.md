# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
[markdownlint](https://dlaa.me/markdownlint/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- A `pytest` CI workflow runs the test suite on Python 3.11, 3.12 and 3.13.
- The `Employer Identification Number (EIN)` column is mapped for organizations as the canonical `TAX_ID`
  (`TAX_ID_TYPE` `EIN`, `TAX_ID_COUNTRY` `US`). Only a well-formed 9-digit value is emitted; the public file's `<UNAVAIL>`
  redaction and the CMS masks are skipped. Tests in `tests/test_identifiers.py`.
- `src/npi_config_upgrade.g2c` upgrades an instance configured by the previous `npi_config_updates.g2c`: it holds only the
  commands added since (`NPI_DEACTIVE`, `PROVIDER_ID` and its attributes, `REF_NPI_ID`). Re-running the full file does not
  work as an upgrade, because `sz_configtool -f` stops at the first attribute that already exists and saves nothing.
- `NPI Status` payload attribute: ACTIVE, DEACTIVATED or REACTIVATED. NPPES has no status column
  (the NPI Registry shows one), so it is derived from the deactivation and reactivation dates via
  `is_deactivated()`, the same test that routes a record to `NPI_DEACTIVE`.
- Payload attributes `Provider Credential Text`, `Provider Other Credential Text`,
  `Certification Date`, `Is Sole Proprietor` and `Is Organization Subpart` (Y/N only; the
  "Not Answered" code X is omitted), and `Credential` on `NPI-OFFICIALS` records.
- `-t/--taxonomyFile` takes the NUCC taxonomy code set CSV and adds a `Taxonomy Desc_n` payload
  attribute for each `Taxonomy Code_n`, built as "Classification, Specialization" to match the NPI
  Registry (e.g. `1223G0001X` -> "Dentist, General Practice"). Codes missing from the code set are
  counted in the stats. The run stops if the file is missing or holds no taxonomy codes.
- Name suffix values and `NPI Status` values are counted per value in the `-l` stats. Tests for these payload
  attributes are in `tests/test_payload.py`.
- Secondary practice locations (`pl_pfile`) are carried on the provider: each address as an extra `ADDR_TYPE: SECONDARY` address
  (deduplicated against the provider's own) and each telephone and fax number as `PHONE_NUMBER` features. Tests in
  `tests/test_secondary_locations.py`.
- `ShuffleWriter`, a bounded-memory reservoir that shuffles records as they are written, plus
  `-S/--shuffleBuffer` to size it (default 250000 records per output file; 0 writes straight
  through and disables shuffling). NPPES ships sorted by NPI, so the records belonging to one
  entity are adjacent in the file; loaded in that order every consumer thread works the same
  entity at once and they all queue on one lock. Adjacent input records land in independent
  reservoir slots, which is what breaks that adjacency (there is no hard bound on how far one
  record can move -- eviction is random), and no second copy of the file is ever written. The
  drain order at close is shuffled too, so it cannot reproduce insertion order. Consequence: up to
  `shuffleBuffer` records per file sit in memory until `close()`, so an output file is complete only
  after a clean exit -- a crashed run must be re-run, as it always had to be.

### Changed

- `REF_NPI_ID` is compared exactly (`EXACT_COMP`) instead of with the fuzzy default `ID_COMP`, so
  neighboring NPIs never score as close. An instance already configured with the fuzzy comparison is upgraded by
  the new `npi_config_upgrade_exact_comp.g2c`; the README says which file applies to which instance.
- The README's configuration step uses the Senzing v4 `sz_configtool -f`; the `.g2c` applies cleanly to a fresh
  configuration on Senzing 4.4.3. The README no longer claims a re-run reports "already exists" for every command, and a
  table says which `.g2c` to apply to a fresh, earlier-version or fuzzy-`REF_NPI_ID` instance. It also documents the
  output files and record shape, the full `--help` (including `--locationRecords`) and how to run the tests.
- Python dependencies now live in `pyproject.toml` instead of `requirements.txt`,
  `development-requirements.txt` and `documentation-requirements.txt`: pandas is a `[project]` dependency,
  and the pinned lint, test, build and documentation tools are `[dependency-groups]`. CI installs with
  `pip install --group all .`, and the `pip-audit` scan covers the project dependency and every group.
- The nameless `NPI-LOCATIONS` records are no longer written by default (their addresses and numbers are on the provider);
  `--locationRecords` writes them as before.
- `NPI-AFFILIATIONS` records are now clustered by ER content. `er_record_id()` derives the
  `RECORD_ID` as a sha1 over the record's normalized (strip, collapse whitespace, upper),
  sorted features, EXCLUDING the `REL_*` disclosure features, so two rows that describe the
  same organization and differ only in which provider they point at collapse onto one
  `RECORD_ID`. Affiliates are accumulated for the whole run and emitted once each by
  `flush_affiliate_records()`, which aggregates every provider pointer that landed on that
  organization onto the single record as `REL_POINTER` entries. Those entries are emitted in
  sorted order, because a set iterates in per-process hash order and the record bytes would
  otherwise differ between two runs on identical input.
- Provider license numbers are now filtered by `check_id_value()` like every other identifier,
  instead of only rejecting the literal `=========`. `check_id_value()` splits the value and
  rejects it if any word is in the ignore list, which now carries all three CMS masks published
  in the NPPES readme (CMS-6060-N) -- `$$$$$$$$$` for a self-reported SSN, `*********` for an
  ITIN and `=========` for an EIN -- alongside `PENDING`, `NA`, `ENROLLED` and `NONE`. Only the
  EIN mask was previously stripped. Engine genericity detection would keep a shared mask out of
  resolution regardless, so this is data hygiene rather than an ER fix.
- `npi_config_updates.g2c` replaces the `OTHER_PROVIDER_ID` and `MEDICAID_PROVIDER_ID` features
  with a single `PROVIDER_ID` feature, behavior `FF` with `ISSUER` compared (both predecessors
  were `F1` and did not compare `ISSUER`), carrying `PROVIDER_ID_NUMBER`, `PROVIDER_ID_STATE`
  and `PROVIDER_ID_ISSUER`. It also registers `REF_NPI_ID`, the provider's own NPI asserted a
  second time as an `A1ES` exclusive feature via `templateAdd`/`GLOBAL_ID`, so that reference
  lists of NPIs carried by other sources cannot resolve distinct providers together.
- Currently-deactivated NPIs (a deactivation date and no reactivation date) are now their own data
  source, `NPI_DEACTIVE`, written to a fifth output file `NPI_DEACTIVE_<period>.json`, so an
  entity that touches a retired NPI is directly queryable. They keep `NPI_NUMBER`, `REF_NPI_ID`
  and `REL_ANCHOR` and carry no `RECORD_TYPE` -- except the 45,630 (of 355,329) that have an
  organization row in `othername_pfile`, which are typed `ORGANIZATION` from that name (Entity
  Type Code is blank on every deactivated row, and no Entity Type 1 NPI ever appears in that
  file). An NPI that was deactivated and later reactivated is active again and stays in
  `NPI-PROVIDERS`.
- Every resolution feature is now emitted in a `FEATURES` array, one object per feature instance,
  instead of at the record root with the usage type encoded as a name prefix. `DATA_SOURCE`,
  `RECORD_ID` and the payload attributes stay at the root. This retires the `PROVIDER_IDS`,
  `PROVIDER_LICENSE_NUMS`, `NPI_NUMBERS`, `REF_NPI_IDS`, `OTHER_NAMES` and `ENDPOINT_LIST`
  sub-lists, which the Senzing analyzer treated as opaque payload and never examined.
- Removed the invented compound phone usage types `BUSINESS-LOCATION_`, `MAILING-LOCATION_`,
  `BUSINESS-FAX_` and `MAILING-FAX_`. A telephone number now carries no `PHONE_TYPE` (NPPES
  publishes no mobile numbers, and `MOBILE` is the only phone label the engine weighs) and a fax
  carries `PHONE_TYPE: FAX`. PHONE objects are de-duplicated by (`PHONE_TYPE`, `PHONE_NUMBER`),
  because the mailing and practice-location numbers are frequently the same number.
- Empty elements are now dropped inside the provider-identifier and provider-license features too,
  so no `"KEY": ""` is emitted anywhere in a record.

### Fixed

- `Taxonomy Group_n` de-duplication is keyed on the group value instead of the column name, so a group repeated in a
  later column is no longer emitted twice.
- Read `Provider Sex Code` (NPPES renamed `Provider Gender Code`), falling back to the old name;
  the mapper previously raised `KeyError` on the first row of 2025+ dissemination files and
  produced no output.
- Load the othername/pl/endpoint reference files as strings: postal codes, phone and fax numbers
  were emitted as JSON integers/floats, dropping leading-zero ZIP codes and rendering faxes as
  `nnnnnnnnnn.0`.
- Emit DBA/former/other organization names from `othername_pfile`; an int-vs-string type-code
  comparison had silently dropped every row. NPPES placeholder `<UNAVAIL>` is filtered alongside
  `NONE`.
- Map `Replacement NPI` as a second `NPI_NUMBER` value (a second `NPI_NUMBER` object in
  `FEATURES`) instead of the unregistered `REPL_NPI_NUMBER` attribute.
- Deactivated NPIs (blank Entity Type Code) are no longer stamped `RECORD_TYPE=ORGANIZATION` with
  an empty organization name; empty-string attributes are never emitted.
- `NPI-LOCATIONS` `RECORD_ID`s are now deterministic (`<NPI>-<sha1 prefix>` of the row's source
  fields) instead of a cursor ordinal, and output is byte-identical across runs.
- The temporary `NPPES.db` is created in a temp directory (or `-w/--workDir`), never in the source
  directory.

### Operator notes

- The `RECORD_ID` scheme changed for `NPI-LOCATIONS` and `NPI-AFFILIATIONS`. Senzing keys records
  on (`DATA_SOURCE`, `RECORD_ID`), so re-loading these outputs onto an existing repository leaves
  the previously loaded copies behind as duplicates. Purge those two data sources before the
  re-load.
- Apply `npi_config_upgrade.g2c` (not a re-run of `npi_config_updates.g2c`) on existing instances to register
  `NPI_DEACTIVE`, `PROVIDER_ID` and `REF_NPI_ID`. The features `PROVIDER_ID` supersedes are left registered on purpose: deleting a
  feature from a configuration that already has data loaded against it is not safe.
- Apply `npi_config_upgrade_exact_comp.g2c` on an instance whose `REF_NPI_ID` is compared by `ID_COMP`, then reload or
  reevaluate the NPI records; existing resolutions stand until they are re-evaluated.

## [1.0.1] - yyyy-mm-dd

### Added to 1.0.1

- Thing 3

### Fixed in 1.0.1

- Thing 2

## [1.0.0] - yyyy-mm-dd

### Added to 1.0.0

- Thing 2
- Thing 1
