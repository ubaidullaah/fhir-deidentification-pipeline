"""Transformations for the FHIR de-identification pipeline.

Every function takes and returns Spark DataFrames, so the Fabric notebooks and the local tests
run exactly the same code.

Tables, in one lakehouse with two schemas:
  identified.bronze_fhir_resources   every delivered resource as raw JSON, never changed
  identified.silver_*                latest version of each resource, flattened, standardized, validated
  identified.silver_quarantine       records that failed validation, with the rule they broke
  identified.pseudonym_crosswalk     source id -> random key, the only way back to a patient
  deidentified.*                     output for analysts, plus quality and privacy results

The de-identification follows the HIPAA Safe Harbor method (45 CFR 164.514(b)(2)) for the
fields this data contains. See docs/deidentification_policy.md.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

RESOURCE_TYPES = ["Patient", "Encounter", "Observation", "Condition", "MedicationRequest"]
SILVER_TABLES = ["silver_patient", "silver_encounter", "silver_observation", "silver_condition",
                 "silver_medication_request"]
DEID_TABLES = ["patient", "encounter", "observation", "condition", "medication_request", "condition_prevalence"]

MRN_SYSTEM = "http://example-hospital.org/fhir/mrn"
SSN_SYSTEM = "http://hl7.org/fhir/sid/us-ssn"
RACE_URL = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-race"
ETHNICITY_URL = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity"
LOINC = "http://loinc.org"
SNOMED = "http://snomed.info/sct"
ICD10 = "http://hl7.org/fhir/sid/icd-10-cm"
RXNORM = "http://www.nlm.nih.gov/research/umls/rxnorm"

# ---------------------------------------------------------------------------
# Schema contracts. Bronze stores raw JSON, so these are applied when silver reads it.
# Only the fields the pipeline uses are listed; anything else in the JSON is ignored.
# ---------------------------------------------------------------------------
_CODING = "ARRAY<STRUCT<system: STRING, code: STRING, display: STRING>>"
_REF = "STRUCT<reference: STRING>"
_META = "STRUCT<versionId: STRING, lastUpdated: STRING>"
_QUANTITY = "STRUCT<value: DOUBLE, unit: STRING, system: STRING, code: STRING>"
_NOTES = "ARRAY<STRUCT<text: STRING>>"

FHIR_SCHEMAS = {
    "Patient": f"""
        id STRING, meta {_META},
        extension ARRAY<STRUCT<url: STRING, extension: ARRAY<STRUCT<url: STRING,
            valueCoding: STRUCT<system: STRING, code: STRING, display: STRING>, valueString: STRING>>>>,
        identifier ARRAY<STRUCT<system: STRING, value: STRING>>,
        name ARRAY<STRUCT<use: STRING, family: STRING, given: ARRAY<STRING>>>,
        telecom ARRAY<STRUCT<system: STRING, value: STRING, use: STRING>>,
        gender STRING, birthDate STRING,
        address ARRAY<STRUCT<use: STRING, line: ARRAY<STRING>, city: STRING, state: STRING, postalCode: STRING>>
    """,
    "Encounter": f"""
        id STRING, meta {_META}, status STRING,
        `class` STRUCT<system: STRING, code: STRING>,
        subject {_REF},
        period STRUCT<`start`: STRING, `end`: STRING>,
        reasonCode ARRAY<STRUCT<coding: {_CODING}, text: STRING>>,
        serviceProvider STRUCT<reference: STRING, display: STRING>
    """,
    "Observation": f"""
        id STRING, meta {_META}, status STRING,
        category ARRAY<STRUCT<coding: {_CODING}>>,
        code STRUCT<coding: {_CODING}, text: STRING>,
        subject {_REF}, encounter {_REF},
        effectiveDateTime STRING,
        valueQuantity {_QUANTITY},
        component ARRAY<STRUCT<code: STRUCT<coding: {_CODING}>, valueQuantity: {_QUANTITY}>>,
        note {_NOTES}
    """,
    "Condition": f"""
        id STRING, meta {_META},
        clinicalStatus STRUCT<coding: {_CODING}>,
        code STRUCT<coding: {_CODING}, text: STRING>,
        subject {_REF}, encounter {_REF},
        onsetDateTime STRING, recordedDate STRING,
        note {_NOTES}
    """,
    "MedicationRequest": f"""
        id STRING, meta {_META}, status STRING, intent STRING,
        medicationCodeableConcept STRUCT<coding: {_CODING}, text: STRING>,
        subject {_REF}, encounter {_REF},
        authoredOn STRING,
        dosageInstruction ARRAY<STRUCT<text: STRING>>,
        note {_NOTES}
    """,
}

# Units are converted to one standard unit per measurement: value * factor + offset.
UNIT_CONVERSIONS = {
    "kg": ("kg", 1.0, 0.0),
    "[lb_av]": ("kg", 0.45359237, 0.0),
    "cm": ("cm", 1.0, 0.0),
    "[in_i]": ("cm", 2.54, 0.0),
    "Cel": ("Cel", 1.0, 0.0),
    "[degF]": ("Cel", 5 / 9, -32 * 5 / 9),
    "/min": ("/min", 1.0, 0.0),
    "mm[Hg]": ("mm[Hg]", 1.0, 0.0),
    "%": ("%", 1.0, 0.0),
}

# Plausible range per LOINC code, in the standard unit. Values outside are data entry errors.
VALID_RANGES = {
    "29463-7": (0.5, 400.0),   # body weight, kg
    "8302-2": (30.0, 250.0),   # body height, cm
    "8310-5": (30.0, 45.0),    # body temperature, Cel
    "8867-4": (20.0, 250.0),   # heart rate, /min
    "8480-6": (50.0, 260.0),   # systolic blood pressure, mm[Hg]
    "8462-4": (20.0, 160.0),   # diastolic blood pressure, mm[Hg]
    "4548-4": (3.0, 20.0),     # HbA1c, %
}

# Validation rules, in the order they are checked. A record is quarantined for the first rule it breaks.
RULES = ["missing_subject", "orphan_patient_ref", "orphan_encounter_ref", "end_before_start",
         "birthdate_in_future", "unknown_unit", "out_of_range"]

# ---------------------------------------------------------------------------
# De-identification policy: every silver column must be listed, or de-identification stops.
#   keep                   safe to share as is
#   remove                 never leaves the identified schema
#   pseudonymize           replaced by a random key from the crosswalk
#   year_only              only the year is kept
#   birth_year_or_90_plus  year only, and no year at all for patients aged 90 or over
#   zip3_or_000            first three digits, or 000 for three-digit areas of 20,000 people or fewer
# ---------------------------------------------------------------------------
DEID_POLICY = {
    "silver_patient": {
        "patient_id": "pseudonymize", "mrn": "remove", "ssn": "remove", "family_name": "remove",
        "given_name": "remove", "gender": "keep", "birth_date": "birth_year_or_90_plus", "phone": "remove",
        "email": "remove", "address_line": "remove", "city": "remove", "state": "keep",
        "postal_code": "zip3_or_000", "race_code": "keep", "race_display": "keep", "ethnicity_code": "keep",
        "ethnicity_display": "keep", "version_id": "remove", "last_updated": "remove",
    },
    "silver_encounter": {
        "encounter_id": "pseudonymize", "patient_id": "pseudonymize", "status": "keep", "class_code": "keep",
        "reason_code": "keep", "reason_display": "keep", "period_start": "year_only", "period_end": "remove",
        "service_provider": "remove", "version_id": "remove", "last_updated": "remove",
    },
    "silver_observation": {
        "observation_id": "remove", "patient_id": "pseudonymize", "encounter_id": "pseudonymize",
        "status": "remove", "category": "keep", "code": "keep", "display": "keep", "effective_at": "year_only",
        "value": "keep", "unit": "keep", "original_value": "remove", "original_unit": "remove",
        "note_text": "remove", "version_id": "remove", "last_updated": "remove",
    },
    "silver_condition": {
        "condition_id": "remove", "patient_id": "pseudonymize", "encounter_id": "pseudonymize",
        "clinical_status": "keep", "snomed_code": "keep", "icd10_code": "keep", "display": "keep",
        "onset_at": "year_only", "recorded_date": "year_only", "note_text": "remove", "version_id": "remove",
        "last_updated": "remove",
    },
    "silver_medication_request": {
        "medication_request_id": "remove", "patient_id": "pseudonymize", "encounter_id": "pseudonymize",
        "status": "keep", "intent": "keep", "rxnorm_code": "keep", "display": "keep", "authored_at": "year_only",
        "dosage_text": "remove", "note_text": "remove", "version_id": "remove", "last_updated": "remove",
    },
}

# Three-digit ZIP areas treated as 20,000 people or fewer. This is a sample list: a real deployment
# builds it from current Census data, as 45 CFR 164.514(b)(2)(i)(B) requires.
SMALL_AREA_ZIP3 = ["036", "059", "063", "102", "203", "556", "692", "790", "821",
                   "823", "830", "831", "878", "879", "884", "890", "893"]

# Patterns the leak check looks for in de-identified values (lowercased before matching).
LEAK_PATTERNS = {
    "ssn_pattern": r"\b\d{3}-\d{2}-\d{4}\b",
    "phone_pattern": r"\(\d{3}\) \d{3}-\d{4}",
    "email_pattern": r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}",
    "mrn_pattern": r"\bmrn\d{7}\b",
}

CROSSWALK_SCHEMA = "resource_type STRING, source_id STRING, pseudo_id STRING, created_at TIMESTAMP"


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _ddl(schema: str) -> str:
    return " ".join(schema.split())


def _first(array_col, predicate):
    """First array element matching the predicate, or null. Safe with ANSI mode on."""
    return F.get(F.filter(array_col, predicate), 0)


def _coding(codeable, system: str):
    return _first(codeable["coding"], lambda c: c["system"] == system)


def _ref_id(reference, resource_type: str):
    extracted = F.regexp_extract(reference, rf"^{resource_type}/(.+)$", 1)
    return F.when(extracted != "", extracted)


def _texts(array_col, field: str = "text"):
    joined = F.array_join(F.transform(array_col, lambda x: x[field]), " | ")
    return F.when(joined != "", joined)


def _rule(*checks):
    """First matching rule name, or null when the record passes every check."""
    expr = None
    for condition, name in checks:
        expr = F.when(condition, F.lit(name)) if expr is None else expr.when(condition, F.lit(name))
    return expr


def _with_found(df: DataFrame, valid: DataFrame, key: str, flag: str) -> DataFrame:
    found = valid.select(key).distinct().withColumn(flag, F.lit(True))
    return df.join(found, key, "left").withColumn(flag, F.coalesce(F.col(flag), F.lit(False)))


def _age(birth, on):
    """Completed years between two dates."""
    return (F.year(on) - F.year(birth)
            - F.when(F.date_format(on, "MMdd") < F.date_format(birth, "MMdd"), 1).otherwise(0))


def _age_band(age):
    return (F.when(age >= 90, "90+").when(age >= 80, "80-89").when(age >= 65, "65-79")
            .when(age >= 50, "50-64").when(age >= 35, "35-49").when(age >= 18, "18-34").otherwise("0-17"))


def _zip3(postal_code):
    zip3 = F.substring(postal_code, 1, 3)
    return F.when(zip3.isin(SMALL_AREA_ZIP3), F.lit("000")).otherwise(zip3)


# ---------------------------------------------------------------------------
# Bronze
# ---------------------------------------------------------------------------
def bronze_records(lines: DataFrame) -> DataFrame:
    """Turn NDJSON lines into bronze rows: the keys pulled out, the JSON kept exactly as delivered.

    `lines` has columns value, _source_file, _export_id and _ingested_at.
    """
    return (
        lines.where(F.length(F.trim("value")) > 0)
        .select(
            F.get_json_object("value", "$.resourceType").alias("resource_type"),
            F.get_json_object("value", "$.id").alias("resource_id"),
            F.expr("try_cast(get_json_object(value, '$.meta.versionId') AS INT)").alias("version_id"),
            F.try_to_timestamp(F.get_json_object("value", "$.meta.lastUpdated")).alias("last_updated"),
            F.col("value").alias("raw_json"),
            "_export_id", "_source_file", "_ingested_at",
        )
    )


def latest_versions(bronze: DataFrame) -> DataFrame:
    """One row per resource: the highest versionId. A re-sent older version never wins."""
    w = Window.partitionBy("resource_type", "resource_id").orderBy(
        F.col("version_id").desc_nulls_last(), F.col("last_updated").desc_nulls_last(),
        F.col("_ingested_at").desc())
    return bronze.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# ---------------------------------------------------------------------------
# Silver: parse, flatten, standardize
# ---------------------------------------------------------------------------
_KEEP = ["version_id", "last_updated", "_source_file", "raw_json"]


def _parse(latest: DataFrame, resource_type: str) -> DataFrame:
    return (latest.where(F.col("resource_type") == resource_type)
            .withColumn("r", F.from_json("raw_json", _ddl(FHIR_SCHEMAS[resource_type]))))


def flatten_patient(parsed: DataFrame) -> DataFrame:
    r = F.col("r")
    name = F.coalesce(_first(r["name"], lambda n: n["use"] == "official"), F.get(r["name"], 0))
    address = F.coalesce(_first(r["address"], lambda a: a["use"] == "home"), F.get(r["address"], 0))

    def omb(url):
        extension = _first(r["extension"], lambda e: e["url"] == url)
        return _first(extension["extension"], lambda e: e["url"] == "ombCategory")["valueCoding"]

    race, ethnicity = omb(RACE_URL), omb(ETHNICITY_URL)
    return parsed.select(
        r["id"].alias("patient_id"),
        _first(r["identifier"], lambda i: i["system"] == MRN_SYSTEM)["value"].alias("mrn"),
        _first(r["identifier"], lambda i: i["system"] == SSN_SYSTEM)["value"].alias("ssn"),
        name["family"].alias("family_name"),
        F.array_join(name["given"], " ").alias("given_name"),
        r["gender"].alias("gender"),
        F.to_date(F.try_to_timestamp(r["birthDate"])).alias("birth_date"),
        _first(r["telecom"], lambda t: t["system"] == "phone")["value"].alias("phone"),
        _first(r["telecom"], lambda t: t["system"] == "email")["value"].alias("email"),
        F.array_join(address["line"], ", ").alias("address_line"),
        address["city"].alias("city"),
        address["state"].alias("state"),
        address["postalCode"].alias("postal_code"),
        race["code"].alias("race_code"),
        race["display"].alias("race_display"),
        ethnicity["code"].alias("ethnicity_code"),
        ethnicity["display"].alias("ethnicity_display"),
        *_KEEP,
    )


def flatten_encounter(parsed: DataFrame) -> DataFrame:
    r = F.col("r")
    reason = _coding(F.get(r["reasonCode"], 0), SNOMED)
    return parsed.select(
        r["id"].alias("encounter_id"),
        _ref_id(r["subject"]["reference"], "Patient").alias("patient_id"),
        r["status"].alias("status"),
        r["class"]["code"].alias("class_code"),
        reason["code"].alias("reason_code"),
        reason["display"].alias("reason_display"),
        F.try_to_timestamp(r["period"]["start"]).alias("period_start"),
        F.try_to_timestamp(r["period"]["end"]).alias("period_end"),
        r["serviceProvider"]["display"].alias("service_provider"),
        *_KEEP,
    )


def flatten_observation(parsed: DataFrame) -> DataFrame:
    """One row per measured value. A blood pressure panel becomes two rows, systolic and diastolic."""
    r = F.col("r")
    values = (
        F.when(F.size(r["component"]) > 0,
               F.transform(r["component"], lambda c: F.struct(
                   _coding(c["code"], LOINC).alias("coding"), c["valueQuantity"].alias("quantity"))))
        .otherwise(F.array(F.struct(
            _coding(r["code"], LOINC).alias("coding"), r["valueQuantity"].alias("quantity"))))
    )
    return (
        parsed.withColumn("v", F.explode(values))
        .select(
            r["id"].alias("observation_id"),
            _ref_id(r["subject"]["reference"], "Patient").alias("patient_id"),
            _ref_id(r["encounter"]["reference"], "Encounter").alias("encounter_id"),
            r["status"].alias("status"),
            F.get(F.get(r["category"], 0)["coding"], 0)["code"].alias("category"),
            F.col("v.coding.code").alias("code"),
            F.col("v.coding.display").alias("display"),
            F.try_to_timestamp(r["effectiveDateTime"]).alias("effective_at"),
            F.col("v.quantity.value").alias("original_value"),
            F.col("v.quantity.code").alias("original_unit"),
            _texts(r["note"]).alias("note_text"),
            *_KEEP,
        )
    )


def standardize_units(observations: DataFrame) -> DataFrame:
    """Convert every value to the standard unit for its measurement. Unknown units give null."""
    unit, factor, offset = None, None, None
    for source, (target, mult, add) in UNIT_CONVERSIONS.items():
        is_unit = F.col("original_unit") == source
        unit = F.when(is_unit, F.lit(target)) if unit is None else unit.when(is_unit, F.lit(target))
        factor = F.when(is_unit, F.lit(mult)) if factor is None else factor.when(is_unit, F.lit(mult))
        offset = F.when(is_unit, F.lit(add)) if offset is None else offset.when(is_unit, F.lit(add))
    return (observations
            .withColumn("unit", unit)
            .withColumn("value", F.round(F.col("original_value") * factor + offset, 2)))


def flatten_condition(parsed: DataFrame) -> DataFrame:
    r = F.col("r")
    snomed = _coding(r["code"], SNOMED)
    return parsed.select(
        r["id"].alias("condition_id"),
        _ref_id(r["subject"]["reference"], "Patient").alias("patient_id"),
        _ref_id(r["encounter"]["reference"], "Encounter").alias("encounter_id"),
        F.get(r["clinicalStatus"]["coding"], 0)["code"].alias("clinical_status"),
        snomed["code"].alias("snomed_code"),
        _coding(r["code"], ICD10)["code"].alias("icd10_code"),
        snomed["display"].alias("display"),
        F.try_to_timestamp(r["onsetDateTime"]).alias("onset_at"),
        F.to_date(F.try_to_timestamp(r["recordedDate"])).alias("recorded_date"),
        _texts(r["note"]).alias("note_text"),
        *_KEEP,
    )


def flatten_medication_request(parsed: DataFrame) -> DataFrame:
    r = F.col("r")
    rxnorm = _coding(r["medicationCodeableConcept"], RXNORM)
    return parsed.select(
        r["id"].alias("medication_request_id"),
        _ref_id(r["subject"]["reference"], "Patient").alias("patient_id"),
        _ref_id(r["encounter"]["reference"], "Encounter").alias("encounter_id"),
        r["status"].alias("status"),
        r["intent"].alias("intent"),
        rxnorm["code"].alias("rxnorm_code"),
        rxnorm["display"].alias("display"),
        F.try_to_timestamp(r["authoredOn"]).alias("authored_at"),
        _texts(r["dosageInstruction"]).alias("dosage_text"),
        _texts(r["note"]).alias("note_text"),
        *_KEEP,
    )


# ---------------------------------------------------------------------------
# Silver: validate and split into clean tables and quarantine
# ---------------------------------------------------------------------------
def _in_range():
    check = None
    for code, (low, high) in VALID_RANGES.items():
        is_code = F.col("code") == code
        within = F.col("value").between(low, high)
        check = F.when(is_code, within) if check is None else check.when(is_code, within)
    return check.otherwise(F.lit(True))


def _child_checks(df: DataFrame, valid_patients: DataFrame, valid_encounters: DataFrame):
    df = _with_found(df, valid_patients, "patient_id", "_patient_found")
    df = _with_found(df, valid_encounters, "encounter_id", "_encounter_found")
    checks = [
        (F.col("patient_id").isNull(), "missing_subject"),
        (~F.col("_patient_found"), "orphan_patient_ref"),
        (F.col("encounter_id").isNotNull() & ~F.col("_encounter_found"), "orphan_encounter_ref"),
    ]
    return df, checks


def _quarantine(df: DataFrame, resource_type: str, id_col: str) -> DataFrame:
    return (df.where(F.col("_rule").isNotNull())
            .select(F.lit(resource_type).alias("resource_type"), F.col(id_col).alias("resource_id"),
                    "version_id", F.col("_rule").alias("rule"), "last_updated", "_source_file", "raw_json")
            .dropDuplicates(["resource_type", "resource_id"]))


def _clean(df: DataFrame) -> DataFrame:
    return df.where(F.col("_rule").isNull()).drop(
        "_rule", "_rank", "_patient_found", "_encounter_found", "raw_json")


def build_silver(bronze: DataFrame) -> dict[str, DataFrame]:
    """Latest version of every resource, flattened, standardized and validated.

    Silver is rebuilt from bronze on every run. A record quarantined because its parent had not
    arrived yet is released automatically on the run after the parent arrives.
    Parents are validated first, so a child of a quarantined parent is quarantined too.
    """
    latest = latest_versions(bronze)

    patients = flatten_patient(_parse(latest, "Patient")).withColumn(
        "_rule", _rule((F.col("birth_date") > F.to_date("last_updated"), "birthdate_in_future")))
    valid_patients = patients.where(F.col("_rule").isNull())

    encounters = _with_found(flatten_encounter(_parse(latest, "Encounter")),
                             valid_patients, "patient_id", "_patient_found")
    encounters = encounters.withColumn("_rule", _rule(
        (F.col("patient_id").isNull(), "missing_subject"),
        (~F.col("_patient_found"), "orphan_patient_ref"),
        (F.col("period_end") < F.col("period_start"), "end_before_start"),
    ))
    valid_encounters = encounters.where(F.col("_rule").isNull())

    observations, checks = _child_checks(
        standardize_units(flatten_observation(_parse(latest, "Observation"))), valid_patients, valid_encounters)
    # Checked per value, decided per observation: if one value of a blood pressure panel fails,
    # the whole observation is quarantined, under the first rule (in RULES order) any value broke.
    checks += [(F.col("unit").isNull(), "unknown_unit"), (~_in_range(), "out_of_range")]
    row_rank = None
    for condition, name in checks:
        rank = F.lit(RULES.index(name) + 1)
        row_rank = F.when(condition, rank) if row_rank is None else row_rank.when(condition, rank)
    observations = (
        observations
        .withColumn("_rank", F.min(row_rank).over(Window.partitionBy("observation_id")))
        # The explicit null check matters: element_at with a null position does not return null here.
        .withColumn("_rule", F.when(F.col("_rank").isNotNull(),
                                    F.element_at(F.array(*[F.lit(r) for r in RULES]), F.col("_rank"))))
    )

    conditions, checks = _child_checks(
        flatten_condition(_parse(latest, "Condition")), valid_patients, valid_encounters)
    conditions = conditions.withColumn("_rule", _rule(*checks))

    medications, checks = _child_checks(
        flatten_medication_request(_parse(latest, "MedicationRequest")), valid_patients, valid_encounters)
    medications = medications.withColumn("_rule", _rule(*checks))

    quarantine = (
        _quarantine(patients, "Patient", "patient_id")
        .unionByName(_quarantine(encounters, "Encounter", "encounter_id"))
        .unionByName(_quarantine(observations, "Observation", "observation_id"))
        .unionByName(_quarantine(conditions, "Condition", "condition_id"))
        .unionByName(_quarantine(medications, "MedicationRequest", "medication_request_id"))
    )
    return {
        "silver_patient": _clean(patients),
        "silver_encounter": _clean(encounters),
        "silver_observation": _clean(observations).select(
            "observation_id", "patient_id", "encounter_id", "status", "category", "code", "display",
            "effective_at", "value", "unit", "original_value", "original_unit", "note_text",
            "version_id", "last_updated", "_source_file"),
        "silver_condition": _clean(conditions),
        "silver_medication_request": _clean(medications),
        "silver_quarantine": quarantine,
    }


# ---------------------------------------------------------------------------
# Pseudonymization
# ---------------------------------------------------------------------------
def empty_crosswalk(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([], CROSSWALK_SCHEMA)


def new_crosswalk_entries(silver: dict[str, DataFrame], crosswalk: DataFrame, run_at) -> DataFrame:
    """Random keys for patients and encounters that do not have one yet.

    The key is a random UUID, not a hash of the source id, so it is not derived from information
    about the person (45 CFR 164.514(c)). uuid() gives a new value every time Spark evaluates it,
    so the caller must save these rows before using them.
    """
    ids = (
        silver["silver_patient"].select(F.lit("Patient").alias("resource_type"),
                                        F.col("patient_id").alias("source_id"))
        .unionByName(silver["silver_encounter"].select(F.lit("Encounter").alias("resource_type"),
                                                       F.col("encounter_id").alias("source_id")))
    )
    return (ids.join(crosswalk.select("resource_type", "source_id"), ["resource_type", "source_id"], "left_anti")
            .withColumn("pseudo_id", F.expr("uuid()"))
            .withColumn("created_at", F.lit(run_at).cast("timestamp")))


# ---------------------------------------------------------------------------
# De-identification
# ---------------------------------------------------------------------------
def policy_gaps(silver: dict[str, DataFrame]) -> list[str]:
    """Silver columns with no de-identification rule, and rules for columns that no longer exist."""
    gaps = []
    for table, rules in DEID_POLICY.items():
        columns = {c for c in silver[table].columns if not c.startswith("_")}
        gaps += [f"{table}.{c} has no rule" for c in sorted(columns - rules.keys())]
        gaps += [f"{table}.{c} is in the policy but not in the table" for c in sorted(rules.keys() - columns)]
    return gaps


def deidentify(silver: dict[str, DataFrame], crosswalk: DataFrame, as_of_date: str) -> dict[str, DataFrame]:
    """Build the de-identified tables. Fails closed: an unclassified column stops the run."""
    gaps = policy_gaps(silver)
    if gaps:
        raise ValueError("De-identification policy is out of date: " + "; ".join(gaps))

    def keys(resource_type, source_col, key_col):
        return (crosswalk.where(F.col("resource_type") == resource_type)
                .select(F.col("source_id").alias(source_col), F.col("pseudo_id").alias(key_col)))

    patient_keys = keys("Patient", "patient_id", "patient_key")
    encounter_keys = keys("Encounter", "encounter_id", "encounter_key")
    as_of = F.to_date(F.lit(as_of_date))

    p = silver["silver_patient"]
    age_now = _age(F.col("birth_date"), as_of)
    patient = p.join(patient_keys, "patient_id").select(
        "patient_key",
        "gender",
        F.when(age_now < 90, F.year("birth_date")).alias("birth_year"),
        _age_band(age_now).alias("age_band"),
        "state",
        _zip3(F.col("postal_code")).alias("zip3"),
        "race_code", "race_display", "ethnicity_code", "ethnicity_display",
    )

    births = p.select("patient_id", "birth_date")
    encounter = (
        silver["silver_encounter"].join(patient_keys, "patient_id").join(encounter_keys, "encounter_id")
        .join(births, "patient_id")
        .select(
            "encounter_key", "patient_key", "status", "class_code", "reason_code", "reason_display",
            F.year("period_start").alias("encounter_year"),
            F.least(_age(F.col("birth_date"), F.col("period_start")), F.lit(90)).alias("age_at_encounter"),
        )
    )

    def child(table):
        return (silver[table].join(patient_keys, "patient_id")
                .join(encounter_keys, "encounter_id", "left"))

    observation = child("silver_observation").select(
        "patient_key", "encounter_key", "category", F.col("code").alias("loinc_code"), "display",
        "value", "unit", F.year("effective_at").alias("observation_year"))
    condition = child("silver_condition").select(
        "patient_key", "encounter_key", "snomed_code", "icd10_code", "display", "clinical_status",
        F.year("onset_at").alias("onset_year"), F.year("recorded_date").alias("recorded_year"))
    medication_request = child("silver_medication_request").select(
        "patient_key", "encounter_key", "rxnorm_code", "display", "status", "intent",
        F.year("authored_at").alias("authored_year"))

    return {
        "patient": patient,
        "encounter": encounter,
        "observation": observation,
        "condition": condition,
        "medication_request": medication_request,
        "condition_prevalence": condition_prevalence(patient, condition),
    }


def condition_prevalence(patient: DataFrame, condition: DataFrame, min_cell: int = 11) -> DataFrame:
    """Share of patients in each age band with each condition.

    Counts from 1 to min_cell - 1 are suppressed, a common rule when publishing health statistics.
    """
    band_size = patient.groupBy("age_band").agg(F.count("*").alias("patients_in_band"))
    with_condition = (
        condition.select("patient_key", "snomed_code", "display").distinct()
        .join(patient.select("patient_key", "age_band"), "patient_key")
        .groupBy("snomed_code", "display", "age_band").agg(F.count("*").alias("patients"))
        .join(band_size, "age_band")
    )
    small = (F.col("patients") > 0) & (F.col("patients") < min_cell)
    return with_condition.select(
        "snomed_code", "display", "age_band", "patients_in_band",
        F.when(~small, F.col("patients")).alias("patients_with_condition"),
        F.when(~small, F.round(100 * F.col("patients") / F.col("patients_in_band"), 1)).alias("prevalence_pct"),
        small.alias("suppressed"),
    )


def audit_log(spark: SparkSession, silver: dict[str, DataFrame], run_id: str, run_at) -> DataFrame:
    """One row per source column per run: what was done to it and how many rows it covered."""
    rows = []
    for table, rules in DEID_POLICY.items():
        count = silver[table].count()
        rows += [(run_id, run_at, table, column, action, count) for column, action in rules.items()]
    return spark.createDataFrame(
        rows, "run_id STRING, run_at TIMESTAMP, source_table STRING, source_column STRING, "
              "action STRING, rows_processed LONG")


# ---------------------------------------------------------------------------
# Privacy and quality checks
# ---------------------------------------------------------------------------
def privacy_risk(patient: DataFrame) -> tuple[DataFrame, DataFrame]:
    """k-anonymity of the de-identified patients over two sets of quasi-identifiers.

    k is the number of patients who share the same values. k = 1 means the combination is unique.
    """
    levels = {
        "birth_year": F.coalesce(F.col("birth_year").cast("string"), F.lit("90+")),
        "age_band": F.col("age_band"),
    }
    classes = None
    for level, age_value in levels.items():
        level_classes = (patient.groupBy(age_value.alias("age_value"), "gender", "zip3")
                         .agg(F.count("*").alias("k")).withColumn("level", F.lit(level)))
        classes = level_classes if classes is None else classes.unionByName(level_classes)
    classes = classes.select("level", "age_value", "gender", "zip3", "k")
    summary = (
        classes.groupBy("level").agg(
            F.sum("k").alias("patients"),
            F.count("*").alias("classes"),
            F.min("k").alias("min_k"),
            F.sum(F.when(F.col("k") == 1, F.col("k")).otherwise(0)).alias("unique_patients"),
            F.sum(F.when(F.col("k") < 5, F.col("k")).otherwise(0)).alias("patients_k_below_5"),
        )
        .withColumn("unique_pct", F.round(100 * F.col("unique_patients") / F.col("patients"), 1))
    )
    return classes, summary


def phi_leak_findings(silver: dict[str, DataFrame], deid: dict[str, DataFrame]) -> DataFrame:
    """Look for identifiers in every column of every de-identified table.

    Two checks: exact matches against the identifiers held in silver (names, MRN, SSN, phone,
    email, street address, source ids), and patterns that look like an SSN, phone number,
    email address or MRN. Returns one row per table, column and check with at least one match.
    """
    p = silver["silver_patient"]
    known = (
        p.select(F.explode(F.array(
            "patient_id", "mrn", "ssn", "phone", "email", "address_line",
            F.concat_ws(" ", "given_name", "family_name"))).alias("v"))
        .unionByName(silver["silver_encounter"].select(F.col("encounter_id").alias("v")))
        .select(F.lower(F.trim("v")).alias("v"))
        .where((F.col("v").isNotNull()) & (F.col("v") != ""))
        .distinct()
        .withColumn("check", F.lit("known_identifier"))
    )

    values = None
    for table, df in deid.items():
        cells = F.array(*[F.struct(F.lit(c).alias("column_name"), F.col(c).cast("string").alias("v"))
                          for c in df.columns])
        table_values = (df.select(F.explode(cells).alias("x"))
                        .select(F.lit(table).alias("table_name"), F.col("x.column_name").alias("column_name"),
                                F.lower(F.trim("x.v")).alias("v"))
                        .where(F.col("v").isNotNull()))
        values = table_values if values is None else values.unionByName(table_values)
    values = values.distinct()

    exact = (values.join(F.broadcast(known), "v")
             .groupBy("table_name", "column_name", "check").agg(F.count("*").alias("matches")))
    patterns = (
        values.select("table_name", "column_name", F.explode(F.array(*[
            F.when(F.col("v").rlike(pattern), F.lit(name)) for name, pattern in LEAK_PATTERNS.items()
        ])).alias("check"))
        .where(F.col("check").isNotNull())
        .groupBy("table_name", "column_name", "check").agg(F.count("*").alias("matches"))
    )
    return exact.unionByName(patterns)


def completeness(silver: dict[str, DataFrame]) -> DataFrame:
    """Share of rows with a value, for every column of every silver table."""
    rows = []
    for table in SILVER_TABLES:
        df = silver[table]
        columns = [c for c in df.columns if not c.startswith("_")]
        counts = df.agg(F.count(F.lit(1)).alias("__rows"), *[F.count(c).alias(c) for c in columns]).first()
        total = counts["__rows"]
        rows += [(table, c, total, counts[c], round(100.0 * counts[c] / total, 1) if total else None)
                 for c in columns]
    spark = silver[SILVER_TABLES[0]].sparkSession
    return spark.createDataFrame(
        rows, "table_name STRING, column_name STRING, rows LONG, populated LONG, populated_pct DOUBLE")


def quarantine_summary(quarantine: DataFrame) -> DataFrame:
    return quarantine.groupBy("resource_type", "rule").agg(F.count("*").alias("records"))


def dq_results(bronze: DataFrame, silver: dict[str, DataFrame], crosswalk: DataFrame,
               deid: dict[str, DataFrame], leaks: DataFrame, privacy_summary: DataFrame) -> DataFrame:
    """Run-level checks. status: fail stops the pipeline, warn and info are reported."""
    results = []

    def add(check, status, value, detail=""):
        results.append((check, status, float(value), detail))

    delivered = bronze.count()
    distinct = bronze.select("resource_type", "resource_id", "version_id").distinct().count()
    add("bronze_duplicate_deliveries", "info", delivered - distinct,
        f"{delivered} rows delivered, {distinct} distinct resource versions")

    by_rule = {r["rule"]: r["count"] for r in silver["silver_quarantine"].groupBy("rule").count().collect()}
    add("quarantined_records", "warn" if by_rule else "pass", sum(by_rule.values()),
        ", ".join(f"{k}: {v}" for k, v in sorted(by_rule.items())))

    gaps = policy_gaps(silver)
    add("deid_policy_coverage", "fail" if gaps else "pass", len(gaps), "; ".join(gaps))

    leak_rows = leaks.collect()
    add("phi_leak_check", "fail" if leak_rows else "pass", sum(r["matches"] for r in leak_rows),
        "; ".join(f"{r['table_name']}.{r['column_name']} {r['check']}" for r in leak_rows))

    split_sources = crosswalk.groupBy("resource_type", "source_id").count().where("count > 1").count()
    shared_keys = crosswalk.groupBy("pseudo_id").count().where("count > 1").count()
    add("crosswalk_one_to_one", "fail" if split_sources or shared_keys else "pass", split_sources + shared_keys,
        f"{split_sources} source ids with several keys, {shared_keys} keys used more than once")

    pairs = {"silver_patient": "patient", "silver_encounter": "encounter", "silver_observation": "observation",
             "silver_condition": "condition", "silver_medication_request": "medication_request"}
    mismatched = [f"{s}={silver[s].count()} vs {d}={deid[d].count()}" for s, d in pairs.items()
                  if silver[s].count() != deid[d].count()]
    add("deid_row_counts", "fail" if mismatched else "pass", len(mismatched), "; ".join(mismatched))

    patients = deid["patient"].select("patient_key")
    encounters = deid["encounter"].select("encounter_key")
    orphans = 0
    for table in ["encounter", "observation", "condition", "medication_request"]:
        orphans += deid[table].join(patients, "patient_key", "left_anti").count()
        if table != "encounter":
            orphans += (deid[table].where(F.col("encounter_key").isNotNull())
                        .join(encounters, "encounter_key", "left_anti").count())
    add("deid_referential_integrity", "fail" if orphans else "pass", orphans,
        "rows whose patient_key or encounter_key has no parent")

    for row in privacy_summary.collect():
        add(f"k_anonymity_{row['level']}", "info", row["unique_patients"],
            f"{row['unique_pct']}% of {row['patients']} patients are unique; "
            f"{row['patients_k_below_5']} are in groups smaller than 5")

    spark = bronze.sparkSession
    return spark.createDataFrame(results, "check STRING, status STRING, value DOUBLE, detail STRING")
