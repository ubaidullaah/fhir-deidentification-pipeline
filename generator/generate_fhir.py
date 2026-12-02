"""Generate synthetic FHIR R4 bulk-export files, with known problems planted and an answer key.

The output imitates three FHIR Bulk Data exports from a hospital EHR: an initial export and two
monthly incremental exports. Each export folder holds one NDJSON file per resource type and a
bulk-data style manifest.json.

Planted problems, all listed in expected/answer_key.json:
  * the same resource version delivered twice, in the same file or in a later export
  * newer versions of patients (address change) and conditions (resolved)
  * invalid records: missing subject, references to unknown patients or encounters, an encounter
    that ends before it starts, a birth date in the future, an unknown unit, an impossible value
  * encounters delivered one export later than their observations, conditions and medications
  * patient names, phone numbers and MRNs typed into free-text notes

Every person, number and address is made up. Phone numbers use the 555-01xx range reserved for
fiction, emails use example.com and SSN-style numbers start with 9, which is never issued.

Only the Python standard library is used.
    python generator/generate_fhir.py --patients 500 --seed 42 --out data
"""
from __future__ import annotations

import argparse
import json
import random
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

EXPORT_DATES = [date(2026, 9, 30), date(2026, 10, 31), date(2026, 11, 30)]
AS_OF = EXPORT_DATES[-1]
HISTORY_START = date(2023, 1, 1)
RESOURCE_TYPES = ["Patient", "Encounter", "Observation", "Condition", "MedicationRequest"]

MRN_SYSTEM = "http://example-hospital.org/fhir/mrn"
SSN_SYSTEM = "http://hl7.org/fhir/sid/us-ssn"
ID_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/v2-0203"
RACE_URL = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-race"
ETHNICITY_URL = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity"
OMB_SYSTEM = "urn:oid:2.16.840.1.113883.6.238"
ACT_CODE_SYSTEM = "http://terminology.hl7.org/CodeSystem/v3-ActCode"
OBS_CATEGORY_SYSTEM = "http://terminology.hl7.org/CodeSystem/observation-category"
CONDITION_CLINICAL_SYSTEM = "http://terminology.hl7.org/CodeSystem/condition-clinical"
LOINC = "http://loinc.org"
SNOMED = "http://snomed.info/sct"
ICD10 = "http://hl7.org/fhir/sid/icd-10-cm"
RXNORM = "http://www.nlm.nih.gov/research/umls/rxnorm"
UCUM = "http://unitsofmeasure.org"

GIVEN_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David",
    "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah",
    "Carlos", "Maria", "Wei", "Mei", "Ahmed", "Fatima", "Raj", "Priya", "Kwame", "Amara", "Diego",
    "Sofia",
]
FAMILY_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez",
    "Martinez", "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore",
    "Jackson", "Martin", "Chen", "Wang", "Khan", "Patel", "Nguyen", "Kim", "Okafor", "Mensah",
    "Silva", "Novak",
]
STREETS = ["Maple", "Oak", "Cedar", "Pine", "Elm", "Washington", "Lake", "Hill", "Park", "River"]
STREET_TYPES = ["St", "Ave", "Rd", "Ln", "Dr", "Ct"]

# (zip, city, state, phone area code)
LARGE_AREA_ZIPS = [
    ("10001", "New York", "NY", "212"), ("60601", "Chicago", "IL", "312"),
    ("94103", "San Francisco", "CA", "415"), ("77002", "Houston", "TX", "713"),
    ("33101", "Miami", "FL", "305"), ("02108", "Boston", "MA", "617"),
    ("98101", "Seattle", "WA", "206"), ("30303", "Atlanta", "GA", "404"),
    ("85004", "Phoenix", "AZ", "602"), ("19103", "Philadelphia", "PA", "215"),
    ("55401", "Minneapolis", "MN", "612"), ("80202", "Denver", "CO", "303"),
]
SMALL_AREA_ZIPS = [
    ("03601", "Acworth", "NH", "603"), ("05901", "Averill", "VT", "802"),
    ("69201", "Valentine", "NE", "402"), ("79001", "Adrian", "TX", "806"),
    ("87801", "Socorro", "NM", "575"), ("89301", "Ely", "NV", "775"),
]
# Kept separate from the pipeline's copy on purpose, so the answer key is computed independently.
SMALL_AREA_ZIP3 = {
    "036", "059", "063", "102", "203", "556", "692", "790", "821",
    "823", "830", "831", "878", "879", "884", "890", "893",
}

RACES = [
    ("2106-3", "White", 0.60), ("2054-5", "Black or African American", 0.14),
    ("2028-9", "Asian", 0.07), ("1002-5", "American Indian or Alaska Native", 0.03),
    ("2076-8", "Native Hawaiian or Other Pacific Islander", 0.02), (None, None, 0.14),
]
ETHNICITIES = [("2135-2", "Hispanic or Latino", 0.19), ("2186-5", "Not Hispanic or Latino", 0.81)]

# key: (SNOMED CT, ICD-10-CM, display, minimum age, probability, medication)
CONDITIONS = {
    "hypertension": ("38341003", "I10", "Hypertension", 30, 0.30, "lisinopril"),
    "diabetes": ("44054006", "E11.9", "Type 2 diabetes mellitus", 30, 0.12, "metformin"),
    "hyperlipidemia": ("55822004", "E78.5", "Hyperlipidemia", 30, 0.20, "atorvastatin"),
    "asthma": ("195967001", "J45.909", "Asthma", 3, 0.08, "albuterol"),
    "depression": ("35489007", "F32.9", "Depressive disorder", 12, 0.10, "sertraline"),
    "copd": ("13645005", "J44.9", "Chronic obstructive pulmonary disease", 45, 0.06, "albuterol"),
    "ckd": ("709044004", "N18.9", "Chronic kidney disease", 50, 0.05, None),
    "obesity": ("414916001", "E66.9", "Obesity", 12, 0.15, None),
}
# key: (RxNorm, display, dosage instruction)
MEDICATIONS = {
    "lisinopril": ("314076", "lisinopril 10 MG Oral Tablet", "Take 1 tablet by mouth once daily"),
    "metformin": ("861007", "metformin hydrochloride 500 MG Oral Tablet",
                  "Take 1 tablet by mouth twice daily with meals"),
    "atorvastatin": ("617310", "atorvastatin 20 MG Oral Tablet", "Take 1 tablet by mouth at bedtime"),
    "albuterol": ("745679", "albuterol 0.09 MG/ACTUAT Metered Dose Inhaler",
                  "Inhale 2 puffs every 4 to 6 hours as needed"),
    "sertraline": ("312940", "sertraline 50 MG Oral Tablet", "Take 1 tablet by mouth once daily"),
}
CHECKUP = ("185349003", "Encounter for check up")

WEIGHT = ("29463-7", "Body weight")
HEIGHT = ("8302-2", "Body height")
TEMPERATURE = ("8310-5", "Body temperature")
HEART_RATE = ("8867-4", "Heart rate")
BP_PANEL = ("85354-9", "Blood pressure panel with all children optional")
SYSTOLIC = ("8480-6", "Systolic blood pressure")
DIASTOLIC = ("8462-4", "Diastolic blood pressure")
HBA1C = ("4548-4", "Hemoglobin A1c/Hemoglobin.total in Blood")

# Alternative units some source systems send, with the factor back to the standard unit.
LB_TO_KG = 0.45359237
IN_TO_CM = 2.54


def ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def age_on(birth: date, on: date) -> int:
    return on.year - birth.year - ((on.month, on.day) < (birth.month, birth.day))


def export_index(moment: datetime) -> int:
    for idx, export_date in enumerate(EXPORT_DATES):
        if moment.date() <= export_date:
            return idx
    raise ValueError(f"{moment} is after the last export")


def export_window(idx: int) -> tuple[date, date]:
    start = HISTORY_START if idx == 0 else EXPORT_DATES[idx - 1] + timedelta(days=1)
    return start, EXPORT_DATES[idx]


def reference(resource_type: str, resource_id: str) -> dict:
    return {"reference": f"{resource_type}/{resource_id}"}


class FhirGenerator:
    def __init__(self, patients: int, seed: int):
        self.rng = random.Random(seed)
        self.n_patients = patients
        self.n_planted = max(2, patients // 100)
        self.deliveries: list[list] = []          # [export index, resource]
        self.delivery_of: dict[tuple, int] = {}   # (type, id, version) -> position in deliveries
        self.patients: dict[str, dict] = {}       # valid patients, latest state
        self.encounters: list[dict] = []          # valid encounters
        self.identifiers: set[str] = set()
        self.source_ids: set[str] = set()
        self.quarantine: dict[str, list[str]] = defaultdict(list)
        self.standardised: dict[str, list] = {}
        self.valid_rows: Counter = Counter()

    # ---------- helpers ----------
    def new_id(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def random_moment(self, day_from: date, day_to: date) -> datetime:
        span = (day_to - day_from).days
        day = day_from + timedelta(days=self.rng.randint(0, max(span, 0)))
        return datetime.combine(day, time(self.rng.randint(7, 19), self.rng.randint(0, 59)), timezone.utc)

    def emit(self, resource: dict) -> None:
        moment = datetime.strptime(resource["meta"]["lastUpdated"], "%Y-%m-%dT%H:%M:%SZ")
        key = (resource["resourceType"], resource["id"], resource["meta"]["versionId"])
        self.delivery_of[key] = len(self.deliveries)
        self.deliveries.append([export_index(moment), resource])

    def pick(self, weighted):
        roll, total = self.rng.random(), 0.0
        for *value, weight in weighted:
            total += weight
            if roll < total:
                return tuple(value)
        return tuple(weighted[-1][:-1])

    # ---------- patients ----------
    def make_address(self):
        zip_row = self.rng.choice(SMALL_AREA_ZIPS) if self.rng.random() < 0.15 else self.rng.choice(LARGE_AREA_ZIPS)
        line = f"{self.rng.randint(10, 9899)} {self.rng.choice(STREETS)} {self.rng.choice(STREET_TYPES)}"
        phone = f"({zip_row[3]}) 555-01{self.rng.randint(0, 99):02d}"
        return line, zip_row, phone

    def patient_resource(self, p: dict, version: int, updated: datetime) -> dict:
        extension = []
        if p["race"][0]:
            extension.append({"url": RACE_URL, "extension": [
                {"url": "ombCategory", "valueCoding": {"system": OMB_SYSTEM, "code": p["race"][0], "display": p["race"][1]}},
                {"url": "text", "valueString": p["race"][1]},
            ]})
        extension.append({"url": ETHNICITY_URL, "extension": [
            {"url": "ombCategory", "valueCoding": {"system": OMB_SYSTEM, "code": p["ethnicity"][0], "display": p["ethnicity"][1]}},
            {"url": "text", "valueString": p["ethnicity"][1]},
        ]})
        line, (zip_code, city, state, _), phone = p["address"]
        return {
            "resourceType": "Patient",
            "id": p["id"],
            "meta": {"versionId": str(version), "lastUpdated": ts(updated)},
            "extension": extension,
            "identifier": [
                {"type": {"coding": [{"system": ID_TYPE_SYSTEM, "code": "MR"}]}, "system": MRN_SYSTEM, "value": p["mrn"]},
                {"type": {"coding": [{"system": ID_TYPE_SYSTEM, "code": "SS"}]}, "system": SSN_SYSTEM, "value": p["ssn"]},
            ],
            "name": [{"use": "official", "family": p["family"], "given": [p["given"]]}],
            "telecom": [
                {"system": "phone", "value": phone, "use": "home"},
                {"system": "email", "value": p["email"]},
            ],
            "gender": p["gender"],
            "birthDate": p["birth_date"].isoformat(),
            "address": [{"use": "home", "line": [line], "city": city, "state": state, "postalCode": zip_code}],
        }

    def remember_identifiers(self, p: dict) -> None:
        line, _, phone = p["address"]
        self.identifiers.update({p["mrn"], p["ssn"], f"{p['given']} {p['family']}", p["email"], phone, line})
        self.source_ids.add(p["id"])

    def new_patient(self, registered: datetime, birth: date) -> dict:
        given, family = self.rng.choice(GIVEN_NAMES), self.rng.choice(FAMILY_NAMES)
        p = {
            "id": self.new_id(),
            "mrn": f"MRN{self.rng.randint(1_000_000, 9_999_999)}",
            "ssn": f"9{self.rng.randint(0, 99):02d}-{self.rng.randint(10, 99)}-{self.rng.randint(1000, 9999)}",
            "given": given,
            "family": family,
            "email": f"{given}.{family}{self.rng.randint(1, 999)}@example.com".lower(),
            "gender": self.pick([("male", 0.48), ("female", 0.48), ("other", 0.02), ("unknown", 0.02)])[0],
            "birth_date": birth,
            "race": self.pick(RACES),
            "ethnicity": self.pick(ETHNICITIES),
            "address": self.make_address(),
            "registered": registered,
            "version": 1,
        }
        self.remember_identifiers(p)
        self.emit(self.patient_resource(p, 1, registered))
        return p

    def random_birth_date(self) -> date:
        roll = self.rng.random()
        if roll < 0.04:
            age = self.rng.randint(90, 101)
        elif roll < 0.20:
            age = self.rng.randint(0, 17)
        else:
            age = self.rng.randint(18, 89)
        return AS_OF - timedelta(days=int(age * 365.25) + self.rng.randint(30, 360))

    # ---------- clinical resources ----------
    def observation(self, enc: dict, code: tuple, value=None, unit=None, ucum=None,
                    components=None, category="vital-signs", subject=True) -> dict:
        obs = {
            "resourceType": "Observation",
            "id": self.new_id(),
            "meta": {"versionId": "1", "lastUpdated": enc["resource"]["meta"]["lastUpdated"]},
            "status": "final",
            "category": [{"coding": [{"system": OBS_CATEGORY_SYSTEM, "code": category}]}],
            "code": {"coding": [{"system": LOINC, "code": code[0], "display": code[1]}]},
            "encounter": reference("Encounter", enc["id"]),
            "effectiveDateTime": ts(enc["start"] + timedelta(minutes=15)),
        }
        if subject:
            obs["subject"] = reference("Patient", enc["patient_id"])
        if components:
            obs["component"] = components
        else:
            obs["valueQuantity"] = {"value": value, "unit": unit, "system": UCUM, "code": ucum}
        return obs

    def quantity(self, code: tuple, value, unit, ucum) -> dict:
        return {"code": {"coding": [{"system": LOINC, "code": code[0], "display": code[1]}]},
                "valueQuantity": {"value": value, "unit": unit, "system": UCUM, "code": ucum}}

    def vitals(self, enc: dict, patient: dict) -> list[dict]:
        age = age_on(patient["birth_date"], enc["start"].date())
        weight_kg = round(self.rng.uniform(50, 120) if age >= 18 else 4 + age * 3 + self.rng.uniform(-1, 2), 1)
        height_cm = round(self.rng.uniform(150, 195) if age >= 18 else 52 + age * 6 + self.rng.uniform(-3, 3), 1)
        temp_c = round(self.rng.uniform(38.0, 39.5) if enc["class"] == "EMER" and self.rng.random() < 0.3
                       else self.rng.uniform(36.1, 37.6), 1)
        out = []

        if self.rng.random() < 0.25:
            obs = self.observation(enc, WEIGHT, round(weight_kg / LB_TO_KG, 1), "lb", "[lb_av]")
        else:
            obs = self.observation(enc, WEIGHT, weight_kg, "kg", "kg")
        self.standardised[obs["id"]] = [WEIGHT[0], weight_kg, "kg"]
        out.append(obs)

        if self.rng.random() < 0.25:
            obs = self.observation(enc, HEIGHT, round(height_cm / IN_TO_CM, 1), "in", "[in_i]")
        else:
            obs = self.observation(enc, HEIGHT, height_cm, "cm", "cm")
        self.standardised[obs["id"]] = [HEIGHT[0], height_cm, "cm"]
        out.append(obs)

        if self.rng.random() < 0.35:
            obs = self.observation(enc, TEMPERATURE, round(temp_c * 9 / 5 + 32, 1), "degF", "[degF]")
        else:
            obs = self.observation(enc, TEMPERATURE, temp_c, "Cel", "Cel")
        self.standardised[obs["id"]] = [TEMPERATURE[0], temp_c, "Cel"]
        out.append(obs)

        out.append(self.observation(enc, HEART_RATE, self.rng.randint(55, 110), "/min", "/min"))
        out.append(self.observation(enc, BP_PANEL, components=[
            self.quantity(SYSTOLIC, self.rng.randint(100, 170), "mm[Hg]", "mm[Hg]"),
            self.quantity(DIASTOLIC, self.rng.randint(60, 100), "mm[Hg]", "mm[Hg]"),
        ]))
        self.valid_rows["observation"] += 6   # five observations, blood pressure has two values
        if "diabetes" in patient["conditions"] and self.rng.random() < 0.5:
            out.append(self.observation(enc, HBA1C, round(self.rng.uniform(5.5, 10.0), 1), "%", "%",
                                        category="laboratory"))
            self.valid_rows["observation"] += 1
        return out

    def phi_note(self, patient: dict) -> str:
        name = f"{patient['given']} {patient['family']}"
        phone = patient["address"][2]
        return self.rng.choice([
            f"Discussed diagnosis with {name}. Callback number {phone}.",
            f"Patient {name} ({patient['mrn']}) asked for a copy of the results.",
            f"Pharmacy to confirm with {name} at {phone} before refill.",
        ])

    def condition_resource(self, enc: dict, patient: dict, key: str, status="active", version=1,
                           updated: str | None = None, cid: str | None = None, note: str | None = None) -> dict:
        snomed, icd10, display, *_ = CONDITIONS[key]
        onset = max(enc["start"] - timedelta(days=self.rng.randint(0, 400)),
                    datetime.combine(patient["birth_date"], time(12), timezone.utc))
        res = {
            "resourceType": "Condition",
            "id": cid or self.new_id(),
            "meta": {"versionId": str(version), "lastUpdated": updated or enc["resource"]["meta"]["lastUpdated"]},
            "clinicalStatus": {"coding": [{"system": CONDITION_CLINICAL_SYSTEM, "code": status}]},
            "code": {"coding": [
                {"system": SNOMED, "code": snomed, "display": display},
                {"system": ICD10, "code": icd10, "display": display},
            ]},
            "subject": reference("Patient", patient["id"]),
            "encounter": reference("Encounter", enc["id"]),
            "onsetDateTime": ts(onset),
            "recordedDate": enc["start"].date().isoformat(),
        }
        if note:
            res["note"] = [{"text": note}]
        return res

    def medication_resource(self, enc: dict, patient_id: str, key: str, note: str | None = None,
                            encounter_ref: str | None = None) -> dict:
        rxnorm, display, dosage = MEDICATIONS[key]
        res = {
            "resourceType": "MedicationRequest",
            "id": self.new_id(),
            "meta": {"versionId": "1", "lastUpdated": enc["resource"]["meta"]["lastUpdated"]},
            "status": "active",
            "intent": "order",
            "medicationCodeableConcept": {"coding": [{"system": RXNORM, "code": rxnorm, "display": display}]},
            "subject": reference("Patient", patient_id),
            "encounter": {"reference": encounter_ref or f"Encounter/{enc['id']}"},
            "authoredOn": ts(enc["start"] + timedelta(minutes=40)),
            "dosageInstruction": [{"text": dosage}],
        }
        if note:
            res["note"] = [{"text": note}]
        return res

    def encounter(self, patient: dict, start: datetime, cls: str, reason: tuple) -> dict:
        duration = {"AMB": timedelta(minutes=self.rng.randint(20, 90)),
                    "EMER": timedelta(hours=self.rng.randint(2, 10)),
                    "IMP": timedelta(days=self.rng.randint(1, 10), hours=self.rng.randint(0, 8))}[cls]
        end = start + duration
        eid = self.new_id()
        res = {
            "resourceType": "Encounter",
            "id": eid,
            "meta": {"versionId": "1", "lastUpdated": ts(end + timedelta(minutes=5))},
            "status": "finished",
            "class": {"system": ACT_CODE_SYSTEM, "code": cls},
            "subject": reference("Patient", patient["id"]),
            "period": {"start": ts(start), "end": ts(end)},
            "reasonCode": [{"coding": [{"system": SNOMED, "code": reason[0], "display": reason[1]}]}],
            "serviceProvider": {"reference": "Organization/example-general", "display": "Example General Hospital"},
        }
        self.source_ids.add(eid)
        return {"id": eid, "patient_id": patient["id"], "start": start, "class": cls, "resource": res,
                "children": []}

    # ---------- main simulation ----------
    def simulate_patient(self) -> None:
        birth = self.random_birth_date()
        registered = self.random_moment(max(HISTORY_START, birth + timedelta(days=1)), AS_OF - timedelta(days=15))
        p = self.new_patient(registered, birth)
        age = age_on(birth, AS_OF)
        p["conditions"] = [k for k, (_, _, _, min_age, prob, _) in CONDITIONS.items()
                           if age >= min_age and self.rng.random() < prob]
        self.patients[p["id"]] = p
        self.valid_rows["patient"] += 1

        visit_days = sorted(self.rng.randint(0, (AS_OF - timedelta(days=1) - registered.date()).days)
                            for _ in range(self.rng.randint(1, 6)))
        encounters = []
        for offset in visit_days:
            day = registered.date() + timedelta(days=offset)
            cls = self.pick([("AMB", 0.70), ("EMER", 0.20), ("IMP", 0.10)])[0]
            if cls == "IMP" and day > AS_OF - timedelta(days=12):
                cls = "AMB"
            start = max(registered + timedelta(hours=1),
                        datetime.combine(day, time(self.rng.randint(7, 19), self.rng.randint(0, 59)), timezone.utc))
            if p["conditions"] and self.rng.random() < 0.6:
                snomed, _, display, *_ = CONDITIONS[self.rng.choice(p["conditions"])]
                reason = (snomed, display)
            else:
                reason = CHECKUP
            enc = self.encounter(p, start, cls, reason)
            self.emit(enc["resource"])
            self.valid_rows["encounter"] += 1
            for obs in self.vitals(enc, p):
                self.emit(obs)
                enc["children"].append(("Observation", obs["id"]))
            encounters.append(enc)
            self.encounters.append(enc)

        for key in p["conditions"]:
            enc = self.rng.choice(encounters)
            note = self.phi_note(p) if self.rng.random() < 0.20 else None
            cond = self.condition_resource(enc, p, key, note=note)
            self.emit(cond)
            self.valid_rows["condition"] += 1
            enc["children"].append(("Condition", cond["id"]))
            if export_index(enc["start"]) == 0 and self.rng.random() < 0.15:
                updated = self.random_moment(EXPORT_DATES[0] + timedelta(days=1), AS_OF - timedelta(days=1))
                resolved = dict(cond, meta={"versionId": "2", "lastUpdated": ts(updated)},
                                clinicalStatus={"coding": [{"system": CONDITION_CLINICAL_SYSTEM, "code": "resolved"}]})
                if self.deliveries[self.delivery_of[("Encounter", enc["id"], "1")]][0] == 0:
                    self.emit(resolved)
            medication = CONDITIONS[key][5]
            if medication:
                note = self.phi_note(p) if self.rng.random() < 0.10 else None
                med = self.medication_resource(enc, p["id"], medication, note=note)
                self.emit(med)
                self.valid_rows["medication_request"] += 1
                enc["children"].append(("MedicationRequest", med["id"]))

        if export_index(registered) == 0 and self.rng.random() < 0.08:
            p["address"] = self.make_address()
            p["version"] = 2
            self.remember_identifiers(p)
            updated = self.random_moment(EXPORT_DATES[0] + timedelta(days=1), AS_OF - timedelta(days=1))
            self.emit(self.patient_resource(p, 2, updated))

    def delay_encounters(self) -> list[dict]:
        """Deliver some October encounters in November, after their observations and conditions."""
        candidates = [e for e in self.encounters
                      if self.deliveries[self.delivery_of[("Encounter", e["id"], "1")]][0] == 1 and e["children"]]
        delayed = self.rng.sample(candidates, min(self.n_planted, len(candidates)))
        for enc in delayed:
            pos = self.delivery_of[("Encounter", enc["id"], "1")]
            moment = self.random_moment(EXPORT_DATES[1] + timedelta(days=1), AS_OF - timedelta(days=1))
            enc["resource"]["meta"]["lastUpdated"] = ts(moment)
            self.deliveries[pos][0] = 2
        return delayed

    def plant_invalid_records(self, delayed: list[dict]) -> None:
        delayed_ids = {e["id"] for e in delayed}
        usable = [e for e in self.encounters if e["id"] not in delayed_ids]
        n = self.n_planted

        for _ in range(n):   # observation without a subject
            enc = self.rng.choice(usable)
            obs = self.observation(enc, WEIGHT, 72.5, "kg", "kg", subject=False)
            self.emit(obs)
            self.quarantine["missing_subject"].append(obs["id"])

        for i in range(n):   # observation in a unit the pipeline does not know
            enc = self.rng.choice(usable)
            obs = self.observation(enc, WEIGHT, 11.4, "st", "[stone_av]")
            self.emit(obs)
            self.quarantine["unknown_unit"].append(obs["id"])

        for i in range(n):   # Fahrenheit value sent as Celsius, or a zero weight
            enc = self.rng.choice(usable)
            if i % 2 == 0:
                obs = self.observation(enc, TEMPERATURE, 98.6, "Cel", "Cel")
            else:
                obs = self.observation(enc, WEIGHT, 0.0, "kg", "kg")
            self.emit(obs)
            self.quarantine["out_of_range"].append(obs["id"])

        patient_list = list(self.patients.values())
        for _ in range(n):   # condition for a patient the source never sent
            enc = self.rng.choice(usable)
            ghost = {"id": self.new_id(), "birth_date": date(1970, 1, 1)}
            cond = self.condition_resource(enc, ghost, "hypertension")
            del cond["encounter"]
            self.emit(cond)
            self.quarantine["orphan_patient_ref"].append(cond["id"])

        for _ in range(n):   # medication order pointing at an encounter that never arrives
            enc = self.rng.choice(usable)
            med = self.medication_resource(enc, enc["patient_id"], "lisinopril",
                                           encounter_ref=f"Encounter/{self.new_id()}")
            self.emit(med)
            self.quarantine["orphan_encounter_ref"].append(med["id"])

        for _ in range(n):   # encounter that ends before it starts
            p = self.rng.choice(patient_list)
            start = self.random_moment(p["registered"].date() + timedelta(days=1), AS_OF - timedelta(days=2))
            enc = self.encounter(p, start, "AMB", CHECKUP)
            enc["resource"]["period"]["end"] = ts(start - timedelta(hours=2))
            enc["resource"]["meta"]["lastUpdated"] = ts(start + timedelta(minutes=30))
            self.emit(enc["resource"])
            self.quarantine["end_before_start"].append(enc["id"])

        for _ in range(n):   # patient born after the export date
            idx = self.rng.randint(0, len(EXPORT_DATES) - 1)
            registered = self.random_moment(*export_window(idx))
            birth = EXPORT_DATES[idx] + timedelta(days=self.rng.randint(10, 400))
            p = self.new_patient(registered, birth)
            self.quarantine["birthdate_in_future"].append(p["id"])

    def add_duplicates(self) -> Counter:
        duplicates = Counter()
        originals = list(self.deliveries)
        for idx, resource in self.rng.sample(originals, max(1, int(len(originals) * 0.012))):
            target = idx if (idx == len(EXPORT_DATES) - 1 or self.rng.random() < 0.5) else idx + 1
            self.deliveries.append([target, json.loads(json.dumps(resource))])
            duplicates[resource["resourceType"]] += 1
        return duplicates

    # ---------- answer key ----------
    def privacy_expectations(self) -> dict:
        def age_band(age: int) -> str:
            for low, label in [(90, "90+"), (80, "80-89"), (65, "65-79"), (50, "50-64"), (35, "35-49"), (18, "18-34")]:
                if age >= low:
                    return label
            return "0-17"

        levels = {
            "birth_year": lambda p, age: "90+" if age >= 90 else str(p["birth_date"].year),
            "age_band": lambda p, age: age_band(age),
        }
        result = {}
        for name, quasi in levels.items():
            classes = Counter()
            members = []
            for p in self.patients.values():
                zip3 = p["address"][1][0][:3]
                zip3 = "000" if zip3 in SMALL_AREA_ZIP3 else zip3
                key = (quasi(p, age_on(p["birth_date"], AS_OF)), p["gender"], zip3)
                classes[key] += 1
                members.append(key)
            result[name] = {
                "classes": len(classes),
                "min_k": min(classes.values()),
                "unique_patients": sum(1 for k in members if classes[k] == 1),
                "patients_k_below_5": sum(1 for k in members if classes[k] < 5),
            }
        return result

    def answer_key(self, duplicates: Counter, delayed: list[dict]) -> dict:
        latest: dict[tuple, int] = {}
        for _, res in self.deliveries:
            key = (res["resourceType"], res["id"])
            latest[key] = max(latest.get(key, 0), int(res["meta"]["versionId"]))
        updated = defaultdict(dict)
        for (rtype, rid), version in latest.items():
            if version > 1:
                updated[rtype][rid] = version

        delayed_children = defaultdict(list)
        for enc in delayed:
            for rtype, rid in enc["children"]:
                delayed_children[rtype].append(rid)

        return {
            "as_of_date": AS_OF.isoformat(),
            "exports": [d.isoformat() for d in EXPORT_DATES],
            "bronze_rows": len(self.deliveries),
            "duplicates": dict(duplicates),
            "distinct_resources": dict(Counter(rtype for rtype, _ in latest)),
            "updated_versions": dict(updated),
            "quarantine": {rule: sorted(ids) for rule, ids in self.quarantine.items()},
            "valid_rows": dict(self.valid_rows),
            "delayed_encounters": sorted(e["id"] for e in delayed),
            "delayed_children": {k: sorted(v) for k, v in delayed_children.items()},
            "standardised_values": self.standardised,
            "patients_90_plus": sorted(pid for pid, p in self.patients.items() if age_on(p["birth_date"], AS_OF) >= 90),
            "small_area_patients": sorted(pid for pid, p in self.patients.items()
                                          if p["address"][1][0][:3] in SMALL_AREA_ZIP3),
            "privacy": self.privacy_expectations(),
            "identifier_strings": sorted(self.identifiers),
            "source_ids": sorted(self.source_ids),
        }

    # ---------- output ----------
    def write(self, out: Path, key: dict) -> None:
        landing = out / "landing"
        by_export = defaultdict(lambda: defaultdict(list))
        for idx, res in self.deliveries:
            by_export[idx][res["resourceType"]].append(res)

        for idx, export_date in enumerate(EXPORT_DATES):
            folder = landing / f"export_{idx + 1:02d}_{export_date.isoformat()}"
            folder.mkdir(parents=True, exist_ok=True)
            output = []
            for rtype in RESOURCE_TYPES:
                rows = by_export[idx][rtype]
                if not rows:
                    continue
                self.rng.shuffle(rows)
                with open(folder / f"{rtype}.ndjson", "w", encoding="utf-8", newline="\n") as fh:
                    for res in rows:
                        fh.write(json.dumps(res, separators=(",", ":")) + "\n")
                output.append({"type": rtype, "url": f"{rtype}.ndjson", "count": len(rows)})
            since = "" if idx == 0 else f"&_since={EXPORT_DATES[idx - 1].isoformat()}T23:59:59Z"
            manifest = {
                "transactionTime": f"{export_date.isoformat()}T23:59:59Z",
                "request": f"https://ehr.example.org/fhir/$export?_type={','.join(RESOURCE_TYPES)}{since}",
                "requiresAccessToken": True,
                "output": output,
                "error": [],
            }
            (folder / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        expected = out / "expected"
        expected.mkdir(parents=True, exist_ok=True)
        (expected / "answer_key.json").write_text(json.dumps(key, indent=1), encoding="utf-8")

    def run(self, out: Path) -> dict:
        for _ in range(self.n_patients):
            self.simulate_patient()
        delayed = self.delay_encounters()
        self.plant_invalid_records(delayed)
        duplicates = self.add_duplicates()
        key = self.answer_key(duplicates, delayed)
        self.write(out, key)
        return key


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--patients", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default="data")
    args = parser.parse_args(argv)

    out = Path(args.out)
    key = FhirGenerator(args.patients, args.seed).run(out)
    print(f"Wrote {key['bronze_rows']:,} resources in {len(EXPORT_DATES)} exports to {out / 'landing'}")
    print(f"Distinct resources: {key['distinct_resources']}")
    print(f"Planted: {sum(key['duplicates'].values())} duplicates, "
          f"{sum(len(v) for v in key['quarantine'].values())} invalid records, "
          f"{len(key['delayed_encounters'])} late encounters")
    return out


if __name__ == "__main__":
    main()
