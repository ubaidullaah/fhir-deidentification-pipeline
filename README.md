# FHIR Data Lake and De-identification on Microsoft Fabric

A sample pipeline that takes FHIR R4 bulk exports from a hospital EHR, cleans and validates them, and produces a de-identified dataset analysts can work with, following the HIPAA Safe Harbor method. It also checks its own output: for identifiers that slipped through, and for how easy the remaining data would be to re-identify.

Built on a Microsoft Fabric lakehouse with PySpark and Delta Lake. All data is synthetic and comes from the generator in this repo.

![Architecture](docs/architecture.png)

## What it does

| Step | Tables |
|---|---|
| Load each bulk export once, keep the raw JSON | `identified.bronze_fhir_resources` |
| Keep the latest version, flatten the nested JSON, standardize units, validate | `identified.silver_*` |
| Hold back records that fail validation, with the rule they broke | `identified.silver_quarantine` |
| Give each patient and encounter a random key | `identified.pseudonym_crosswalk` |
| Remove or generalize identifiers | `deidentified.patient`, `encounter`, `observation`, `condition`, `medication_request` |
| Check for leaks, measure re-identification risk, report data quality | `deidentified.dq_results`, `phi_leak_findings`, `privacy_risk_summary`, `dq_completeness` |

Everything identifiable stays in the `identified` schema. Analysts only need the `deidentified` one.

## Why FHIR data is hard, and how this handles it

* **Deeply nested JSON.** A patient's MRN, SSN, race and address all sit in arrays of structs. Bronze stores the raw JSON, and silver applies a schema contract when it reads it. Codes are picked by code system (LOINC, SNOMED CT, ICD-10-CM, RxNorm), never by position in the array.
* **Versions and re-deliveries.** The same resource can arrive several times, and an older version can arrive after a newer one. Silver keeps the highest `versionId`, whatever order the files came in.
* **Mixed units.** Weight arrives in kg or lb, height in cm or inches, temperature in °C or °F. Each measurement is converted to one unit. An unknown unit is quarantined, not guessed.
* **Records that arrive before their parent.** An observation can land one export before its encounter. Silver is rebuilt from bronze on every run, so the observation waits in quarantine and is released on the first run after the encounter arrives.
* **Bad records don't block good ones.** A record that fails validation goes to quarantine with the rule it broke and its raw JSON. Its children are held back too, so the clean tables never point at something missing.

## How de-identification works

The full policy, mapped to the 18 Safe Harbor identifiers, is in [docs/deidentification_policy.md](docs/deidentification_policy.md). The main points:

* **The policy is code.** Every silver column has an action in `DEID_POLICY`: keep, remove, pseudonymize, year only, and so on. If a new column appears in the source and nobody has classified it, de-identification stops.
* **Random keys, not hashes.** The rule allows a re-identification code only if it isn't derived from information about the person. The keys are random UUIDs, saved once in a crosswalk that never leaves the identified schema, so a patient keeps the same key from run to run.
* **Dates become years.** Patients aged 90 or over get no birth year at all. ZIP codes become three digits, or `000` for areas with 20,000 people or fewer.
* **Free text is dropped, not scrubbed.** The generator types names, phone numbers and MRNs into clinical notes on purpose, and none of it reaches the output.
* **Leak check after every run.** Every value in every de-identified table is compared with every identifier held in silver, and also checked for anything shaped like an SSN, phone number, email or MRN. Any match fails the run.
* **Re-identification risk is measured.** The pipeline reports k-anonymity on age, gender and three-digit ZIP, so a privacy officer can see how many patients are still unique.

## How it is tested

The generator plants known problems and records them in an answer key: duplicate deliveries, newer versions, seven kinds of invalid record, encounters delivered a month late, and identifiers hidden in free text. The tests run the real transformation code twice: first on two exports, then on all three, reusing the crosswalk from the first run. They check that:

* bronze keeps every delivery, and the duplicate count matches what was planted
* the latest version wins, even when an older one is re-sent later
* quarantine holds **exactly** the planted invalid records, with nothing missed and nothing extra
* every converted value is within rounding of the true value
* records waiting for a late encounter are held in the first run and released in the second
* patient keys stay the same across runs, are random, and map one-to-one
* no name, MRN, SSN, phone, email, street address or source id from the generator appears anywhere in the de-identified tables
* patients aged 90 or over and small ZIP areas are generalized, and no de-identified table has a date column
* every column has a rule, and an unclassified column stops de-identification
* the leak check passes clean data and catches a planted leak
* k-anonymity matches a calculation the generator makes on its own

The 14 tests pass on Spark 3.5 and Spark 4.1 (the Spark versions of Fabric Runtime 1.3 and 2.0), with ANSI SQL mode on.

## Results on the default dataset

500 patients, 12,160 resources in three monthly exports (`python generator/generate_fhir.py`, seed 42):

| Result | Value |
|---|---|
| Delivered | 12,160 resources, 144 of them duplicate deliveries |
| Valid records | 500 patients, 1,765 encounters, 10,668 observation values, 396 conditions, 317 medication requests |
| Quarantined | 35 records, 5 for each of the 7 rules: all of the planted ones and nothing else |
| Leak check | 0 identifiers found in the de-identified tables |
| Patients unique on birth year, gender and ZIP3 | 391 of 500 (78.2%) |
| Unique when birth year is replaced by an age band | 59 of 500 (11.8%) |

The last two rows are why the privacy check exists. Safe Harbor output can still leave most people unique in a small population, and wider age groups cut that sharply. What level is acceptable is a privacy officer's decision; the pipeline gives them the number.

## Project layout

```
generator/generate_fhir.py      synthetic FHIR bulk exports plus the answer key
src/fhir_transforms.py          every transformation, as pure DataFrame functions
notebooks/                      Fabric notebooks: 01 bronze, 02 silver, 03 de-identify, 04 quality and privacy
scripts/run_local.py            run the whole pipeline locally, without Fabric
tests/test_pipeline.py          end-to-end tests against the answer key
docs/                           architecture diagram and de-identification policy
```

All the logic is in `src/fhir_transforms.py`. The notebooks only read and write tables, so the code the tests check is the code Fabric runs.

## Run it in Microsoft Fabric

1. Generate the data: `python generator/generate_fhir.py --out data`
2. In a Fabric workspace, create a lakehouse with **Lakehouse schemas** enabled. It is on by default.
3. Upload `data/landing` to the lakehouse as `Files/landing`, and `src/fhir_transforms.py` to `Files/code`.
4. Import the four notebooks from `notebooks/` and attach the lakehouse to each as its default lakehouse.
5. Run them in order: `01_bronze_ingest`, `02_silver_standardize`, `03_deidentify`, `04_quality_and_privacy`. To schedule them, chain the four in a Data Pipeline.

To see the incremental behavior, upload only `export_01` and `export_02` first and run all four notebooks. Then upload `export_03` and run them again. The records that were waiting for late encounters are released, and every patient keeps the key it got in the first run.

## Run it locally

Needs Python 3.11 and Java 17.

```
pip install -r requirements-dev.txt
python generator/generate_fhir.py --out data
python scripts/run_local.py --data data --out output
pytest tests
```

`run_local.py` prints the quarantine, privacy and quality results, and saves every output table as CSV in `output/`.

## Design choices

* **One lakehouse, two schemas.** This keeps the sample simple. In production I'd put the de-identified tables in a separate workspace that analysts can access, and keep the identified data restricted to the data engineering team.
* **Silver is rebuilt on every run.** That is what releases held-back records automatically once their parent arrives. At larger volumes I'd re-validate only the quarantined records and the new deliveries.
* **Years, not shifted dates.** Date shifting keeps intervals such as length of stay, but a shifted date still has a month and day, which Safe Harbor doesn't allow.
* **Real code systems, synthetic people.** LOINC, SNOMED CT, ICD-10-CM and RxNorm codes are used for realism. Every person, number and address is made up: phone numbers use the 555-01xx range reserved for fiction, emails use example.com, and SSN-style numbers start with 9, which is never issued.

## Next steps at production scale

* The list of small three-digit ZIP areas built from current Census data (the list in the code is a sample)
* A de-identification step for clinical text, so notes can be kept instead of dropped
* Expert Determination, for use cases that need exact intervals between dates
* More resource types: Procedure, Immunization, DiagnosticReport
* Review of the policy by a privacy officer before any real data goes through it

---

Muhammad Ubaid, Senior Data Engineer · [LinkedIn](https://linkedin.com/in/ubaidusman)
