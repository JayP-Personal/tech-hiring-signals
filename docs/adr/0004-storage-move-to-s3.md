# 0004. Storage Move to S3

- **Status:** Accepted / Supersedes the storage choice from ADR 0001
- **Date:** 2026-12-12

## Context
Snowflake free trial ended, and this project is intended to be $0 cost, so need to switch service. I want to become acquainted with AWS cloud storage, so looking into S3 through a free plan (6 months or $200). Each day without collecting data is data missing so need to get this up and running quickly. No data was stored in Snowflake, so no data migration required.

## Options considered
1. Amazon S3 + Athena. More experience with AWS, but costs money.
2. AWS free plan to use S3 + DuckDB locally. I'd learn less AWS, but stays $0 cost.
3. DuckDB only, locally. No AWS, but stays $0 cost.

## Decision
Option 2. Zero cost is necessary, and I still get some experience with AWS.  Raw JSON files land in S3 and are never changed. DuckDB reads them directly; dbt builds the staging and mart tables in a local DuckDB file; Airflow still orchestrates. 

## Consequences
After 6 months or budget depletion in AWS, data will need to be synced to local storage before these deadlines are reached. A budget alert will be necessary in AWS. Local storage means backups will be necessary. 
