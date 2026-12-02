"""End-to-end tests: generate data with known problems, run the real pipeline, compare with the answer key.

The pipeline runs twice: once on the first two exports, then on all three with the crosswalk from
the first run, the same way the Fabric notebooks run month after month.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pytest
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
for folder in ("src", "scripts", "generator"):
    sys.path.insert(0, str(ROOT / folder))

import fhir_transforms as ft  # noqa: E402
import generate_fhir  # noqa: E402
import run_local  # noqa: E402

UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


@pytest.fixture(scope="session")
def data_dir(tmp_path_factory):
    out = tmp_path_factory.mktemp("fhir")
    generate_fhir.main(["--patients", "120", "--seed", "7", "--out", str(out)])
    return out


@pytest.fixture(scope="session")
def answer_key(data_dir):
    return json.loads((data_dir / "expected" / "answer_key.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def spark():
    session = run_local.local_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def partial(spark, data_dir):
    return run_local.run_pipeline(spark, data_dir / "landing", exports=2)


@pytest.fixture(scope="session")
def full(spark, data_dir, partial):
    return run_local.run_pipeline(spark, data_dir / "landing", crosswalk=partial["crosswalk"])


def ids(df, column):
    return {r[0] for r in df.select(column).collect()}


def quarantine_by_rule(result):
    found = {}
    for row in result["silver"]["silver_quarantine"].select("rule", "resource_id").collect():
        found.setdefault(row["rule"], set()).add(row["resource_id"])
    return found


def test_bronze_keeps_every_delivery(full, answer_key):
    bronze = full["bronze"]
    assert bronze.count() == answer_key["bronze_rows"]
    distinct = bronze.select("resource_type", "resource_id", "version_id").distinct().count()
    assert bronze.count() - distinct == sum(answer_key["duplicates"].values())


def test_silver_keeps_the_latest_version(full, answer_key):
    silver = full["silver"]
    for resource_type, table, key in [("Patient", "silver_patient", "patient_id"),
                                      ("Condition", "silver_condition", "condition_id")]:
        expected = answer_key["updated_versions"].get(resource_type, {})
        assert expected, f"generator planted no {resource_type} updates"
        actual = {r[key]: r["version_id"] for r in silver[table].select(key, "version_id").collect()}
        assert all(actual[i] == v for i, v in expected.items())


def test_quarantine_matches_the_planted_problems_exactly(full, answer_key):
    expected = {rule: set(found) for rule, found in answer_key["quarantine"].items()}
    assert quarantine_by_rule(full) == expected


def test_valid_records_reach_silver(full, answer_key):
    silver, expected = full["silver"], answer_key["valid_rows"]
    assert silver["silver_patient"].count() == expected["patient"]
    assert silver["silver_encounter"].count() == expected["encounter"]
    assert silver["silver_observation"].count() == expected["observation"]
    assert silver["silver_condition"].count() == expected["condition"]
    assert silver["silver_medication_request"].count() == expected["medication_request"]


def test_units_are_standardized(full, answer_key):
    # Sources round to 0.1 of their own unit and silver rounds to 0.01, so the most a value can be off
    # is half a source step, converted, plus half an output step.
    tolerance = {unit: 0.05 * factor + 0.005 + 1e-9
                 for unit, factor in {"kg": 0.45359237, "cm": 2.54, "Cel": 5 / 9}.items()}
    rows = {r["observation_id"]: r for r in full["silver"]["silver_observation"]
            .where(F.col("code").isin("29463-7", "8302-2", "8310-5")).collect()}
    expected = answer_key["standardised_values"]
    assert set(rows) == set(expected)
    for obs_id, (code, value, unit) in expected.items():
        row = rows[obs_id]
        assert row["unit"] == unit
        assert abs(row["value"] - value) <= tolerance[unit], (obs_id, row["value"], value)


def test_late_encounters_hold_their_records_then_release_them(partial, full, answer_key):
    children = {i for found in answer_key["delayed_children"].values() for i in found}
    assert children
    assert children <= quarantine_by_rule(partial).get("orphan_encounter_ref", set())

    released = (ids(full["silver"]["silver_observation"], "observation_id")
                | ids(full["silver"]["silver_condition"], "condition_id")
                | ids(full["silver"]["silver_medication_request"], "medication_request_id"))
    assert children <= released
    assert not children & ids(full["silver"]["silver_quarantine"], "resource_id")


def test_pseudonyms_stay_the_same_across_runs(partial, full):
    before = {(r["resource_type"], r["source_id"]): r["pseudo_id"] for r in partial["crosswalk"].collect()}
    after = {(r["resource_type"], r["source_id"]): r["pseudo_id"] for r in full["crosswalk"].collect()}
    assert before
    assert all(after[k] == v for k, v in before.items())
    assert len(after) > len(before)


def test_crosswalk_keys_are_random_and_one_to_one(full, answer_key):
    rows = full["crosswalk"].collect()
    keys = [r["pseudo_id"] for r in rows]
    assert len(keys) == len(set(keys))
    assert len({(r["resource_type"], r["source_id"]) for r in rows}) == len(rows)
    assert all(UUID.match(k) for k in keys)
    assert not set(keys) & set(answer_key["source_ids"])


def test_no_identifier_reaches_the_deidentified_tables(full, answer_key):
    cells = []
    for df in full["deid"].values():
        for row in df.collect():
            cells += [str(v).lower() for v in row if v is not None]
    text = "\n".join(cells)
    leaked = [i for i in answer_key["identifier_strings"] if i.lower() in text]
    assert not leaked
    assert not set(cells) & {s.lower() for s in answer_key["source_ids"]}


def test_safe_harbor_generalization(full, answer_key):
    keys = {r["source_id"]: r["pseudo_id"] for r in full["crosswalk"].where("resource_type = 'Patient'").collect()}
    patients = {r["patient_key"]: r for r in full["deid"]["patient"].collect()}

    assert answer_key["patients_90_plus"]
    for pid in answer_key["patients_90_plus"]:
        row = patients[keys[pid]]
        assert row["birth_year"] is None and row["age_band"] == "90+"

    small = set(answer_key["small_area_patients"])
    assert small
    for pid, key in keys.items():
        if key in patients:
            zip3 = patients[key]["zip3"]
            assert (zip3 == "000") == (pid in small)
            assert re.fullmatch(r"\d{3}", zip3) and zip3 not in ft.SMALL_AREA_ZIP3

    for name, df in full["deid"].items():
        assert not [f.name for f in df.schema.fields if f.dataType.typeName() in ("date", "timestamp")], name
    assert full["deid"]["encounter"].agg(F.max("age_at_encounter")).first()[0] <= 90


def test_every_column_has_a_rule_and_is_audited(spark, full):
    silver = full["silver"]
    assert ft.policy_gaps(silver) == []
    assert full["audit_log"].count() == sum(len(rules) for rules in ft.DEID_POLICY.values())

    with_new_column = dict(silver, silver_patient=silver["silver_patient"].withColumn("nickname", F.lit("x")))
    with pytest.raises(ValueError, match="nickname has no rule"):
        ft.deidentify(with_new_column, full["crosswalk"], full["as_of"])


def test_leak_check_passes_clean_data_and_catches_a_leak(full):
    assert full["leaks"].count() == 0

    patient = full["silver"]["silver_patient"].first()
    leaked = full["deid"]["patient"].limit(1).withColumn("notes", F.lit(
        f"{patient['given_name']} {patient['family_name']}")).withColumn("mrn", F.lit(patient["mrn"]))
    findings = ft.phi_leak_findings(full["silver"], dict(full["deid"], patient=leaked))
    checks = {(r["column_name"], r["check"]) for r in findings.collect()}
    assert ("notes", "known_identifier") in checks
    assert ("mrn", "known_identifier") in checks
    assert ("mrn", "mrn_pattern") in checks


def test_k_anonymity_matches_an_independent_calculation(full, answer_key):
    summary = {r["level"]: r for r in full["privacy_summary"].collect()}
    for level, expected in answer_key["privacy"].items():
        row = summary[level]
        assert row["classes"] == expected["classes"]
        assert row["min_k"] == expected["min_k"]
        assert row["unique_patients"] == expected["unique_patients"]
        assert row["patients_k_below_5"] == expected["patients_k_below_5"]


def test_quality_checks_pass(full):
    failed = [r for r in full["dq"].collect() if r["status"] == "fail"]
    assert not failed, failed
