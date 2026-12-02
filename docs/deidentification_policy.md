# De-identification policy

The de-identified tables follow the HIPAA Safe Harbor method, 45 CFR 164.514(b)(2). Safe Harbor lists 18 kinds of identifiers that must be removed. The table below shows each one, where it appears in this data and what the pipeline does with it.

The rules are code, not just this document: `DEID_POLICY` in `src/fhir_transforms.py` gives every silver column an action, and de-identification stops if any column is missing from it.

## The 18 Safe Harbor identifiers

| | Identifier | In this data | What the pipeline does |
|---|---|---|---|
| A | Names | Patient family and given names; names typed into notes | Removed. Free-text notes are removed. |
| B | Geographic subdivisions smaller than a state | Street, city, ZIP code | Street and city removed. ZIP code reduced to its first three digits, or `000` where the three-digit area has 20,000 people or fewer. State kept. |
| C | All elements of dates except year, and ages over 89 | Birth date, encounter start and end, observation, onset, recorded and order dates | Only the year is kept. Patients aged 90 or over get no birth year and the age band `90+`. Age at encounter is capped at 90, meaning 90 or older. |
| D | Telephone numbers | Patient phone; phone numbers typed into notes | Removed. Notes removed. |
| E | Fax numbers | Not in this data | |
| F | Email addresses | Patient email | Removed. |
| G | Social Security numbers | Patient SSN | Removed. |
| H | Medical record numbers | Patient MRN; MRNs typed into notes | Removed. Notes removed. |
| I | Health plan beneficiary numbers | Not in this data | |
| J | Account numbers | Not in this data | |
| K | Certificate or license numbers | Not in this data | |
| L | Vehicle identifiers | Not in this data | |
| M | Device identifiers | Not in this data | |
| N | Web URLs | Not in this data | |
| O | IP addresses | Not in this data | |
| P | Biometric identifiers | Not in this data | |
| Q | Full-face photographs | Not in this data | |
| R | Any other unique identifying number or code | FHIR resource ids | Patient and encounter ids replaced by random keys (see below). All other resource ids removed. |

The service provider name is removed too. It isn't one of the 18 identifiers, but a small provider can narrow down where a patient lives.

## Random keys instead of ids

Analysts need to link a patient's encounters, observations and conditions, so patient and encounter ids are replaced by keys rather than dropped. 45 CFR 164.514(c) allows a re-identification code only if it is not derived from information about the individual, so the keys are random UUIDs, not hashes of the source id. A hash of an MRN or a FHIR id is derived from it, and anyone holding the source ids could rebuild the mapping.

The mapping from source id to key is kept in `identified.pseudonym_crosswalk` and never leaves the identified schema. Keys are created once and reused, so a patient keeps the same key across runs.

Spark's `uuid()` returns a new value every time it is evaluated. The notebook saves new keys to the crosswalk table first and only then reads them back for the joins. Without that step, two tables built in the same run could get different keys for the same patient.

## What is deliberately not done

**Date shifting.** Shifting each patient's dates by a random number of days keeps intervals such as length of stay. A shifted date still has a month and day, which Safe Harbor does not allow, so date shifting would need the other method in the rule, Expert Determination. This pipeline keeps years only.

**Scrubbing free text.** Rule-based scrubbing can miss a name typed in an unexpected way, so notes and dosage text are dropped. Keeping them would need a dedicated de-identification step for clinical text, tested on real notes.

## Checks after de-identification

**Leak check.** Every value in every de-identified table is compared with every identifier held in silver: names, MRN, SSN, phone, email, street address and source ids. It is also checked for anything shaped like an SSN, phone number, email or MRN. Any match fails the run.

**Re-identification risk.** Safe Harbor also requires that the organization has no actual knowledge that the remaining information could identify someone. To inform that judgment, the pipeline measures k-anonymity: how many patients share the same birth year (or age band), gender and three-digit ZIP. A group of one means that combination is unique. The pipeline reports the result; it doesn't decide what is acceptable.

**Small counts.** `condition_prevalence` suppresses counts from 1 to 10, a common rule when publishing health statistics.

**Audit log.** Each run writes one row per source column to `deidentified.deid_audit_log`: the action taken and how many rows it covered.

## Before using this approach on real data

This is a sample on synthetic data, not a compliance sign-off. A real deployment needs:

* the list of small three-digit ZIP areas built from current Census data (the list in the code is a sample)
* a check against the current text of the regulation and the HHS guidance
* review and approval by the organization's privacy officer
