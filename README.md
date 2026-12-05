<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/senzing-logo-dark-theme.png">
    <img src="assets/senzing-logo-light-theme.png" alt="Senzing" width="240">
  </picture>
</p>

<h1 align="center">mapper-npi</h1>

<img src="assets/ember-rule.svg" alt="" width="100%" height="4">

## Overview

The [npi_mapper.py] Python script converts the [NPPES NPI Registry] dissemination files into JSON records for the
SENZING® SDK. The registry is a free directory of all National Provider Identifier (NPI) records published by the US
government.

Loading this data needs additional data sources, features and attributes. They are in [npi_config_updates.g2c], plus
two upgrade files for instances configured by an earlier version of this mapper.

## Contents

1. [Prerequisites]
2. [Installation]
3. [Configuring the Senzing SDK]
4. [Running the mapper]
5. [Output]
6. [Loading the records]
7. [Tests]
8. [Mapping other data sources]

### Prerequisites

- Python 3.11 or higher (CI runs 3.11, 3.12 and 3.13)
- The runtime dependencies in [requirements.txt] (pandas):

  ```console
  python3 -m pip install --requirement requirements.txt
  ```

- Senzing SDK v4 (the configuration files are verified on Senzing SDK 4.4.3)

### Installation

Clone this repository, or place the following files in a directory of your choice:

- [npi_mapper.py]
- [requirements.txt]
- [npi_config_updates.g2c]
- [npi_config_upgrade.g2c] (only to upgrade an instance configured by an earlier version)
- [npi_config_upgrade_exact_comp.g2c] (only to upgrade an instance whose `REF_NPI_ID` is compared fuzzily)

### Configuring the Senzing SDK

Apply the configuration once per instance. You may want to add these updates to a master configuration file for all
your data sources. Pick the file from where the instance's configuration is today:

| The instance's configuration | Apply |
| --- | --- |
| Has no NPI settings (a fresh configuration) | [npi_config_updates.g2c] |
| Came from a mapper version before `REF_NPI_ID` existed | [npi_config_upgrade.g2c] |
| Has `REF_NPI_ID` compared by `ID_COMP` | [npi_config_upgrade_exact_comp.g2c] |
| Has `REF_NPI_ID` compared by `EXACT_COMP` | Nothing: it is current |

To see which you have, run `getFeature REF_NPI_ID` and `getComparisonCall REF_NPI_ID` in `sz_configtool`. No
`REF_NPI_ID` feature means an earlier version; `"function": "ID_COMP"` means apply the exact-comparison upgrade.

Apply the file from your Senzing project directory:

```console
sz_configtool -f <path-to-file>/npi_config_updates.g2c
```

`-f` processes every command in the file without a confirmation prompt, prints a status line after each command and
saves the configuration at the end. On Senzing SDK v3 and earlier the tool was `G2ConfigTool.py`.

#### Why re-running the full file does not upgrade

On a re-run (verified on 4.4.3) a data source or feature that already exists is reported as "already exists" and
skipped, but the first `addAttribute` that already exists is an error: `sz_configtool -f` stops at that command, exits
non-zero and saves nothing. The configuration is left as it was, so a re-run is harmless, but it also applies nothing
new. That is why the upgrade files exist.

#### Upgrading from an earlier mapper version

[npi_config_upgrade.g2c] holds only the commands added since the previous `npi_config_updates.g2c`:

```console
sz_configtool -f <path-to-file>/npi_config_upgrade.g2c
```

It adds the `NPI_DEACTIVE` data source, `PROVIDER_ID` (behavior `FF`, with `ISSUER` compared), which consolidates the
separate `OTHER_PROVIDER_ID` and `MEDICAID_PROVIDER_ID` features, and `REF_NPI_ID` (behavior `A1ES`, compared
exactly). The features it replaces are deliberately left registered: deleting a feature from a configuration that
already has data loaded against it is not safe. Verified on 4.4.3 against a configuration built from the previous
`npi_config_updates.g2c`.

#### Upgrading `REF_NPI_ID` to an exact comparison

`REF_NPI_ID` is compared exactly (`EXACT_COMP`). It was first registered with the fuzzy template default (`ID_COMP`),
which scores neighboring NPIs as close. [npi_config_upgrade_exact_comp.g2c] swaps the comparison; the feature and its
loaded values are unchanged:

```console
sz_configtool -f <path-to-file>/npi_config_upgrade_exact_comp.g2c
```

Already-resolved entities keep their current resolution until they are re-evaluated; reload or reevaluate the NPI
records to apply the new comparison to them. Verified on 4.4.3.

#### Record ID changes

The `RECORD_ID` scheme changed for `NPI-LOCATIONS` and `NPI-AFFILIATIONS`: both are now derived from record content
rather than a row ordinal. Records are keyed on (`DATA_SOURCE`, `RECORD_ID`), so re-loading onto an existing
repository leaves the old copies behind as duplicates. Purge those two data sources before re-loading them.

### Running the mapper

Download the raw files from [https://download.cms.gov/nppes/NPI_Files.html]. The full monthly download contains many
files. The mapper uses these:

- `npidata_pfile_<period>.csv`: the main provider file
- `othername_pfile_<period>.csv`: additional names providers are known by
- `endpoint_pfile_<period>.csv`: emails and websites for providers and their affiliated organizations
- `pl_pfile_<period>.csv`: secondary practice locations for each provider

The period (for example `20050523-20201108`) depends on the date of the download.

```console
python3 src/npi_mapper.py --help
usage: npi_mapper.py [-h] -i SOURCEDIR -f FILEPERIOD -o OUTPUTFILEPATH [-l LOGFILENAME]
                     [-w WORKDIR] [-S SHUFFLEBUFFER] [-t TAXONOMYFILE] [--locationRecords]

options:
  -h, --help            show this help message and exit
  -i SOURCEDIR, --sourceDir SOURCEDIR
                        directory in which the source files are located
  -f FILEPERIOD, --filePeriod FILEPERIOD
                        the period portion of the NPPES file naming convention such as
                        "20050523-20201108"
  -o OUTPUTFILEPATH, --outFileDir OUTPUTFILEPATH
                        the file or directory to write the JSON files to
  -l LOGFILENAME, --logFileName LOGFILENAME
                        optional statistics output file name
  -w WORKDIR, --workDir WORKDIR
                        optional local directory for the temporary NPPES.db sqlite file (default:
                        a fresh system temp directory; never the source directory, which may be a
                        shared/read-only mount)
  -S SHUFFLEBUFFER, --shuffleBuffer SHUFFLEBUFFER
                        records held in the in-memory shuffle reservoir per output file (default
                        250000; 0 disables shuffling). NPPES is sorted by NPI, so same-entity
                        records are adjacent and loading them in file order serialises the
                        consumer fleet on one lock -- see ShuffleWriter. Cost is roughly this many
                        records resident per output file.
  -t TAXONOMYFILE, --taxonomyFile TAXONOMYFILE
                        optional NUCC taxonomy code set csv (nucc_taxonomy_<ver>.csv from nucc.org);
                        when given, each Taxonomy Code_n payload gets a matching Taxonomy Desc_n
  --locationRecords     also write the nameless NPI-LOCATIONS records (default off: secondary
                        locations are carried on the provider)
```

Example:

```console
python3 src/npi_mapper.py -i ./NPPES_Data_Dissemination_November_2020/ -f 20050523-20201108 -o ./output
```

`-o` names either a directory, which gets one file per data source, or a file, which gets every record:

```console
python3 src/npi_mapper.py -i ./NPPES_Data_Dissemination_November_2020/ -f 20050523-20201108 -o ./output/npi-yyyy-mm-dd.json
```

To add taxonomy descriptions, download the current CSV from the
[NUCC taxonomy code set] page and pass it with -t:

```console
python3 src/npi_mapper.py -i ./NPPES_Data_Dissemination_November_2020/ -f 20050523-20201108 -o ./output -t ./nucc_taxonomy_261.csv
```

`-l <logFileName>` writes statistics and examples of what was mapped, which helps when debugging a mapping.

Records are shuffled as they are written (see `-S`), so an output file is complete only after a clean exit. Re-run a
crashed run.

### Output

Each line of an output file is one JSON record. With `-o` set to a directory, the mapper writes:

| File | Data source | Records |
| --- | --- | --- |
| `NPI_PROVIDERS_<period>.json` | `NPI-PROVIDERS` | One per active NPI, `RECORD_ID` = the NPI |
| `NPI_OFFICIALS_<period>.json` | `NPI-OFFICIALS` | The authorized official of an organization, pointing at its NPI |
| `NPI_AFFILIATIONS_<period>.json` | `NPI-AFFILIATIONS` | One per distinct affiliated organization, pointing at every NPI that lists it |
| `NPI_DEACTIVE_<period>.json` | `NPI_DEACTIVE` | One per currently deactivated NPI (deactivated and not reactivated) |
| `NPI_LOCATIONS_<period>.json` | `NPI-LOCATIONS` | Empty unless `--locationRecords` is given |

`DATA_SOURCE`, `RECORD_ID` and the payload attributes are at the root of a record. Every resolution feature is one
object in the `FEATURES` array. An abbreviated provider record (values replaced with placeholders):

```json
{
  "DATA_SOURCE": "NPI-PROVIDERS",
  "RECORD_ID": "1234567890",
  "FEATURES": [
    {"RECORD_TYPE": "ORGANIZATION"},
    {"NPI_NUMBER": "1234567890"},
    {"REF_NPI_ID": "1234567890"},
    {"REL_ANCHOR_KEY": "1234567890", "REL_ANCHOR_DOMAIN": "NPI"},
    {"NAME_TYPE": "PRIMARY", "NAME_ORG": "EXAMPLE DENTAL ARTS"},
    {"ADDR_TYPE": "BUSINESS", "ADDR_LINE1": "1 MAIN ST", "ADDR_CITY": "SPRINGFIELD", "ADDR_STATE": "VA", "ADDR_POSTAL_CODE": "12345", "ADDR_COUNTRY": "US"},
    {"PHONE_NUMBER": "5555550100"},
    {"TAX_ID_TYPE": "EIN", "TAX_ID_NUMBER": "12-3456789", "TAX_ID_COUNTRY": "US"}
  ],
  "Taxonomy Code_1": "261QD0000X (primary)",
  "Provider Enumeration Date": "01/01/2020"
}
```

Empty values are never emitted, and phone numbers are de-duplicated by (`PHONE_TYPE`, `PHONE_NUMBER`). A telephone
number carries no `PHONE_TYPE`; a fax carries `PHONE_TYPE: FAX`.

#### Identifiers

| NPPES column | Feature | Notes |
| --- | --- | --- |
| `NPI`, `Replacement NPI` | `NPI_NUMBER` and `REF_NPI_ID` | `REF_NPI_ID` (custom, `A1ES`, compared exactly) keeps distinct NPIs apart |
| `Employer Identification Number (EIN)` | `TAX_ID` with `TAX_ID_TYPE` `EIN`, `TAX_ID_COUNTRY` `US` | Organizations only, and only a 9-digit value |
| `Provider License Number_n` / `State Code_n` | `PROVIDER_LICENSE` (custom) | `PROVIDER_LICENSE_NUMBER`, `PROVIDER_LICENSE_STATE` |
| `Other Provider Identifier_n` / `Type Code_n` / `State_n` / `Issuer_n` | `PROVIDER_ID` (custom) | `PROVIDER_ID_NUMBER`, `PROVIDER_ID_STATE`, `PROVIDER_ID_ISSUER` |

The public NPPES file redacts the EIN column (`<UNAVAIL>`), so `TAX_ID` appears only when the mapper is run over a
file that carries it. `TAX_ID` is a stock feature and needs no configuration. Identifier values that are CMS masks or
placeholders (`$$$$$$$$$`, `*********`, `=========`, `PENDING`, `NA`, `ENROLLED`, `NONE`) are skipped.

#### Payload attributes

Besides the features used for resolution, provider records carry these payload attributes when populated:

- `NPI Status` - ACTIVE, DEACTIVATED or REACTIVATED. NPPES has no status column, so it is computed from
  the deactivation and reactivation dates, using the same test that routes a record to `NPI_DEACTIVE`.
- `Provider Enumeration Date`, `Last Update Date`, `Certification Date`
- `NPI Deactivation Reason Code`, `NPI Deactivation Date`, `NPI Reactivation Date`
- `Provider Credential Text`, `Provider Other Credential Text`
- `Is Sole Proprietor`, `Is Organization Subpart` (Y or N; "not answered" is omitted)
- `Parent Organization LBN`
- `Taxonomy Code_n` (marked "(primary)"), `Taxonomy Desc_n` (with -t), `Taxonomy Group_n`

Authorized official records carry `Title or Position`, `Provider Name` and `Credential`.

#### Secondary practice locations

The secondary practice locations (`pl_pfile`) are carried on the provider itself: each location's address as an extra
`ADDR_TYPE: SECONDARY` address (once, and not when it repeats an address the provider already has) and its telephone
and fax numbers as `PHONE_NUMBER` features. The nameless `NPI-LOCATIONS` records are no longer written by default;
`--locationRecords` writes them as well.

### Loading the records

Each line of each output file is one record. With the Senzing SDK v4, add every line of every file through
`SzEngine.add_record()` or your usual loader. The NPPES file holds about 9.8 million NPIs, so a full load can take
hours depending on your hardware.

On Senzing SDK v3 and earlier, the `G2Loader.py` utility loads the files from your project directory:

```console
python3 G2Loader.py -f ./output/NPI_PROVIDERS_20050523-20201108.json
python3 G2Loader.py -f ./output/NPI_OFFICIALS_20050523-20201108.json
python3 G2Loader.py -f ./output/NPI_AFFILIATIONS_20050523-20201108.json
python3 G2Loader.py -f ./output/NPI_DEACTIVE_20050523-20201108.json
```

### Tests

The tests run the mapping functions against a verbatim NPPES row in `tests/fixtures/` and need no Senzing SDK install.

```console
python3 -m pip install --requirement requirements.txt --requirement development-requirements.txt
python3 -m pytest tests
```

CI runs them on Python 3.11, 3.12 and 3.13, alongside pylint, a spell check and a `pip-audit` scan of both
requirements files.

### Mapping other data sources

While not required, look for the following identifiers in your other data sets:

- NPI number
- Other provider licenses issued by states
- Medicare provider IDs
- Any other provider IDs

[Configuring the Senzing SDK]: #configuring-the-senzing-sdk
[https://download.cms.gov/nppes/NPI_Files.html]: https://download.cms.gov/nppes/NPI_Files.html
[Installation]: #installation
[Loading the records]: #loading-the-records
[Mapping other data sources]: #mapping-other-data-sources
[NPPES NPI Registry]: https://npiregistry.cms.hhs.gov
[npi_config_updates.g2c]: src/npi_config_updates.g2c
[npi_config_upgrade.g2c]: src/npi_config_upgrade.g2c
[npi_config_upgrade_exact_comp.g2c]: src/npi_config_upgrade_exact_comp.g2c
[npi_mapper.py]: src/npi_mapper.py
[NUCC taxonomy code set]: https://www.nucc.org/index.php/code-sets-mainmenu-41/provider-taxonomy-mainmenu-40/csv-mainmenu-57
[Output]: #output
[Prerequisites]: #prerequisites
[requirements.txt]: requirements.txt
[Running the mapper]: #running-the-mapper
[Tests]: #tests
