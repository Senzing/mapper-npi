"""Tests for the provider and official payload attributes (npi_mapper.map_npi / map_auth): NPI Status, the credential,
certification and Y/N flag columns, the official's Credential, the -t NUCC taxonomy descriptions and their stats.

The provider is the verbatim NPPES fixture row with individual columns overridden; the taxonomy code set is the
synthetic tests/fixtures/nucc_taxonomy_sample.csv (UTF-8 with a BOM, as nucc.org ships it).
"""

import json
import os

import pytest

from conftest import FIXTURES, provider_row

NUCC_SAMPLE = os.path.join(FIXTURES, "nucc_taxonomy_sample.csv")
NUCC_NO_CODES = os.path.join(FIXTURES, "nucc_taxonomy_no_codes.csv")


@pytest.fixture(name="taxonomy")
def fixture_taxonomy(mapper):
    """The mapper with the synthetic NUCC sample loaded through the -t code path; emptied again afterwards."""
    mapper.load_taxonomy_file(NUCC_SAMPLE)
    yield mapper
    mapper.TAXONOMY_DESCRIPTIONS.clear()


def stat_count(mapper, source, key):
    return mapper.statPack.get(source, {}).get(key, {}).get("count", 0)


@pytest.mark.parametrize(
    "deactivated, reactivated, status, source",
    [
        ("", "", "ACTIVE", "NPI-PROVIDERS"),
        ("05/23/2015", "", "DEACTIVATED", "NPI_DEACTIVE"),
        ("05/23/2015", "06/01/2016", "REACTIVATED", "NPI-PROVIDERS"),
        ("", "06/01/2016", "REACTIVATED", "NPI-PROVIDERS"),
        ("  ", "  ", "ACTIVE", "NPI-PROVIDERS"),
    ],
)
def test_npi_status_matches_the_data_source(mapper, deactivated, reactivated, status, source):
    row = provider_row()
    row["NPI Deactivation Date"] = deactivated
    row["NPI Reactivation Date"] = reactivated
    produced = json.loads(mapper.map_npi(row))
    assert produced["NPI Status"] == status
    assert produced["DATA_SOURCE"] == source
    assert stat_count(mapper, source, "NPI Status: " + status) == 1


@pytest.mark.parametrize(
    "column, value",
    [
        ("Provider Credential Text", "DDS"),
        ("Provider Other Credential Text", "MD, PHD"),
        ("Certification Date", "01/02/2020"),
    ],
)
def test_credential_and_certification_payload(mapper, column, value):
    row = provider_row()
    row[column] = value
    produced = json.loads(mapper.map_npi(row))
    assert produced[column] == value
    assert stat_count(mapper, "NPI-PROVIDERS", "UNMAPPED: " + column) == 1


@pytest.mark.parametrize("column", ["Provider Credential Text", "Provider Other Credential Text", "Certification Date"])
@pytest.mark.parametrize("value", ["", "NONE"])
def test_credential_and_certification_non_values_are_omitted(mapper, column, value):
    row = provider_row()
    row[column] = value
    assert column not in json.loads(mapper.map_npi(row))


@pytest.mark.parametrize("column", ["Is Sole Proprietor", "Is Organization Subpart"])
@pytest.mark.parametrize("value, emitted", [("Y", True), ("N", True), ("X", False), ("", False)])
def test_yes_no_flags_omit_not_answered(mapper, column, value, emitted):
    row = provider_row()
    row[column] = value
    produced = json.loads(mapper.map_npi(row))
    if emitted:
        assert produced[column] == value
        assert stat_count(mapper, "NPI-PROVIDERS", "UNMAPPED: " + column) == 1
    else:
        assert column not in produced
        assert stat_count(mapper, "NPI-PROVIDERS", "UNMAPPED: " + column) == 0


def test_official_carries_credential_and_suffix_stat(mapper):
    row = provider_row()
    row["Authorized Official Credential Text"] = "DDS"
    row["Authorized Official Name Suffix Text"] = "JR."
    produced = json.loads(mapper.map_auth(row, "EXAMPLE DENTAL ARTS"))
    assert produced["Credential"] == "DDS"
    assert stat_count(mapper, "NPI-OFFICIALS", "CREDENTIAL") == 1
    assert stat_count(mapper, "NPI-OFFICIALS", "NAME_SUFFIX: JR.") == 1


def test_official_without_credential_has_none(mapper):
    produced = json.loads(mapper.map_auth(provider_row(), "EXAMPLE DENTAL ARTS"))
    assert "Credential" not in produced
    assert stat_count(mapper, "NPI-OFFICIALS", "CREDENTIAL") == 0


def test_organization_record_writes_the_official_with_credential(mapper):
    row = provider_row()
    row["Authorized Official Credential Text"] = "MD"
    mapper.map_npi(row)
    officials = [json.loads(x) for x in mapper.Officials_outFile.getvalue().splitlines()]
    assert [o["Credential"] for o in officials] == ["MD"]


def test_individual_name_suffix_stats(mapper):
    row = provider_row()
    row.update(
        {
            "Entity Type Code": "1",
            "Provider Last Name (Legal Name)": "EXAMPLE",
            "Provider First Name": "TEST",
            "Provider Name Suffix Text": "III",
            "Provider Other Last Name": "SAMPLE",
            "Provider Other First Name": "TEST",
            "Provider Other Last Name Type Code": "1",
            "Provider Other Name Suffix Text": "SR.",
        }
    )
    mapper.map_npi(row)
    assert stat_count(mapper, "NPI-PROVIDERS", "NAME_SUFFIX: III") == 1
    assert stat_count(mapper, "NPI-PROVIDERS", "OTHER NAME_SUFFIX: SR.") == 1


def test_load_taxonomy_descriptions(mapper):
    """Classification and Specialization joined; Classification alone when no Specialization; Display Name when neither;
    a row without a Code is skipped; the BOM does not corrupt the Code header."""
    assert mapper.load_taxonomy_descriptions(NUCC_SAMPLE) == {
        "1223G0001X": "Dentist, General Practice",
        "261QD0000X": "Clinic/Center, Dental",
        "122300000X": "Dentist",
        "999900000X": "Synthetic Display Name",
    }


def test_taxonomy_descriptions_follow_each_code(taxonomy):
    row = provider_row()
    row["Healthcare Provider Taxonomy Code_2"] = "1223G0001X"
    row["Healthcare Provider Taxonomy Code_3"] = "246ZS0400X"
    produced = json.loads(taxonomy.map_npi(row))
    assert produced["Taxonomy Code_1"] == "261QD0000X (primary)"
    assert produced["Taxonomy Desc_1"] == "Clinic/Center, Dental"
    assert produced["Taxonomy Code_2"] == "1223G0001X"
    assert produced["Taxonomy Desc_2"] == "Dentist, General Practice"
    assert produced["Taxonomy Code_3"] == "246ZS0400X"
    assert "Taxonomy Desc_3" not in produced
    # only the populated code missing from the code set is counted, never the empty slots
    missing = taxonomy.statPack["NPI-PROVIDERS"]["TAXONOMY_CODE_NOT_IN_NUCC"]
    assert missing == {"count": 1, "examples": ["246ZS0400X"]}


def test_no_taxonomy_file_means_no_descriptions(mapper):
    assert not mapper.TAXONOMY_DESCRIPTIONS
    produced = json.loads(mapper.map_npi(provider_row()))
    assert produced["Taxonomy Code_1"] == "261QD0000X (primary)"
    assert not [k for k in produced if k.startswith("Taxonomy Desc_")]
    assert stat_count(mapper, "NPI-PROVIDERS", "TAXONOMY_CODE_NOT_IN_NUCC") == 0


@pytest.mark.parametrize("file_spec", [os.path.join(FIXTURES, "no_such_taxonomy.csv"), NUCC_NO_CODES])
def test_taxonomy_file_missing_or_empty_aborts(mapper, file_spec):
    with pytest.raises(SystemExit) as exited:
        mapper.load_taxonomy_file(file_spec)
    assert exited.value.code == 2
    assert not mapper.TAXONOMY_DESCRIPTIONS
