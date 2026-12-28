# AWS ingestion: position poller and bridge

Record of the AWS resources behind the position poller (document 02, §2; ADR-0003) and the bridge (ADR-0009),
created in the console on 2026-12-27 and 2026-12-28. Region: **Asia Pacific (Mumbai) `ap-south-1`**. Every resource is tagged `project = delhi-bus-lakehouse`.
No account IDs, ARNs with account numbers, or secrets are stored in this repository.

## Resources

| Resource | Name | Key settings | Why |
|---|---|---|---|
| S3 bucket | `delhi-bus-raw-ravisingh` | Public access blocked; ACLs disabled; SSE-S3; versioning off; Object Lock off | 14-day transit buffer, not the archive (NFR-04); the permanent copy lives in Databricks |
| S3 lifecycle rule | `expire-raw-after-14-days` | Prefix `raw/`; expire after 14 days; delete incomplete multipart uploads after 1 day | Retention by storage rules, never by code (FR-11) |
| SSM parameter | `/delhi-bus/rt-api-key` | SecureString, `alias/aws/ssm`, standard tier | The API key, encrypted and readable only by the poller role (NFR-07) |
| CloudWatch log group | `/aws/lambda/delhi-bus-poller` | Retention 14 days | Logs would otherwise be kept forever |
| IAM policy | `delhi-bus-poller-policy` | [`poller-policy.json`](poller-policy.json): `s3:PutObject` on `raw/*`, `ssm:GetParameter` on one parameter, own log group only | Least privilege (NFR-08) |
| IAM role | `delhi-bus-poller-role` | Trusted by Lambda only; the policy above, nothing else | Temporary credentials, no access keys |
| Lambda function | `delhi-bus-poller` | Python 3.12, arm64, 256 MB, timeout 50 s, async retries 0; code in [`ingestion/lambda/lambda_function.py`](../../ingestion/lambda/lambda_function.py) | Timeout under the 60 s schedule, so runs never overlap; a live feed cannot be fetched late, so no platform retries |
| Lambda environment | `RT_URL`, `BUCKET`, `PARAM_NAME` | Configuration only; the key is never an environment variable | Same code everywhere; only configuration changes |
| EventBridge schedule | `delhi-bus-poller-every-minute` | Rate 1 minute; flexible time window off; retries off | Even 60 s spacing for M1, DQ-02 and arrival interpolation |
| SNS topic | `delhi-bus-alerts` | Email subscription (confirmed) | Destination for alarms |
| CloudWatch alarm | `delhi-bus-no-invocations-15min` | Invocations, Sum, 5 min, < 1 for 3 of 3, missing data = breaching | Schedule stopped: nothing runs, so there are no errors to count (FR-42) |
| CloudWatch alarm | `delhi-bus-polls-failing-15min` | Errors, Sum, 5 min, ≥ 3 for 3 of 3, missing data = not breaching | Runs happen but fail: API down or poller broken (FR-42) |
| AWS Budget | `delhi-bus-monthly` | USD 1.00 monthly, credits excluded, alerts at 100% actual and forecasted | M8 |

## Bridge (S3 to Databricks)

Created 2026-12-28 (ADR-0009, which replaced the GitHub Actions bridge of ADR-0007). Code:
[`ingestion/bridge/lambda_function.py`](../../ingestion/bridge/lambda_function.py) (handler),
[`s3_to_volume.py`](../../ingestion/bridge/s3_to_volume.py) (copy logic) and
[`databricks_files.py`](../../ingestion/bridge/databricks_files.py) (standard-library Files API client).

| Resource | Name | Key settings | Why |
|---|---|---|---|
| SSM parameter | `/delhi-bus/databricks-token` | SecureString, `alias/aws/ssm`, standard tier; token comment `lambda-bridge`, 90 days, expires 2027-03-28 | Used by the bridge only; rotating it is a data change, not a deployment |
| CloudWatch log group | `/aws/lambda/delhi-bus-bridge` | Retention 14 days; created before the function | The role cannot create log groups, so retention can never fall back to "never expire" |
| IAM policy | `delhi-bus-bridge-lambda-policy` | [`bridge-lambda-policy.json`](bridge-lambda-policy.json): `s3:ListBucket` limited to `raw/*`, `s3:GetObject` on `raw/*`, `ssm:GetParameter` on one parameter, own log group only | The bridge never writes or deletes in S3 (document 02, §6.2) |
| IAM role | `delhi-bus-bridge-lambda-role` | Trusted by Lambda only; the policy above, nothing else (no `AWSLambdaBasicExecutionRole`) | Temporary credentials, no access keys |
| Lambda function | `delhi-bus-bridge` | Python 3.12, arm64, 256 MB, timeout 10 min, async retries 0; description records the deployed commit | The next hourly run, with its 26-hour lookback, is the retry |
| Lambda environment | `BUCKET`, `VOLUME_ROOT`, `DATABRICKS_HOST`, `TOKEN_PARAM`, `LOOKBACK_HOURS` (26); optional `COPY_WORKERS` (default 8) | Configuration only; the token is never an environment variable | Same code everywhere; only configuration changes |
| EventBridge schedule | `delhi-bus-bridge-hourly` | `cron(7 * * * ? *)`, Asia/Kolkata; flexible time window off; retries off; payload `{}`; its own role, allowed to invoke this function only | Runs on time, unlike GitHub's scheduler |
| CloudWatch alarm | `delhi-bus-bridge-no-invocations` | Invocations, Sum, 1 h, < 1 for 2 of 2, missing data = breaching | Schedule stopped: silence becomes an alarm |
| CloudWatch alarm | `delhi-bus-bridge-errors` | Errors, Sum, 1 h, ≥ 1 for 2 of 2, missing data = not breaching | Two failed hours in a row means a persistent cause (token, IAM, Databricks); one transient failure heals at the next run |

Each run looks back 26 hours, copies files missing from `/Volumes/transit/raw/landing/<source>/dt=YYYY-MM-DD/`, up to
8 at a time, and re-copies a file whose size differs from S3 (a damaged earlier copy). It stops starting copies a minute
before its timeout and reports the rest as `deferred`; the next run continues. Each run logs one JSON summary line:

```
{"lookback_hours": 26.0, "listed": 2412, "present": 2348, "copied": 64, "repaired": 0, "deferred": 0, "failed": 0}
```

**Backfill after an outage:** invoke the function asynchronously from the console **Test** tab with
`{"lookback_hours": N}` (1 to 336). About 2,000 files fit in one run; repeat until `deferred` is 0.

**Measured (2026-12-28):** an hourly run copying a full hour of files (120) takes about 35 s and 115 MB of memory; copying runs at about 0.25 s a file
with 8 workers, against 1.7 s one at a time.

## What the poller writes

```
raw/vehicle_positions/dt=YYYY-MM-DD/vp_YYYYMMDDTHHMMSS.pb    snapshot, unchanged
raw/poll_log/dt=YYYY-MM-DD/poll_YYYYMMDDTHHMMSS.json         one JSON line per attempt
```

The Lambda does not decode protobuf. `entity_count` and `feed_ts` of the poll log (document 03, §3.6) are filled in
bronze, where the parser can be fixed and data reprocessed.

## Changing the code

The poller and the bridge are deployed the same way:

1. Edit the code and run its tests: `python tests/test_lambda_poller.py` for the poller; `python tests/test_bridge.py`,
   `python tests/test_databricks_files.py` and `python tests/test_bridge_lambda.py` for the bridge (needs `requirements-dev.txt`).
2. Merge through a pull request (`main` is protected by the GitHub ruleset `protect-main`: pull request required,
   no force pushes, no deletion).
3. Paste the merged files into the Lambda console (poller: `lambda_function.py`; bridge: `lambda_function.py`,
   `s3_to_volume.py`, `databricks_files.py`) and **Deploy**, so the deployed code always matches `main`.
   Record the commit in the function's description.
4. Poller: run the `manual` test event once and check the two new S3 objects. Bridge: invoke `lookback-3h`
   asynchronously and check the summary line (`failed` 0).

## Known gaps

- **Alarm test:** CloudShell was unavailable (account verification), so the alarms could not be forced into ALARM
  with `aws cloudwatch set-alarm-state`. The SNS email path was tested by publishing a message. Force-test all four
  alarms once CloudShell works.
- **Partial failures** (some polls failing, not most) do not trigger an alarm; they are caught next day by DQ-01.
- **Free plan ends 2027-02-10.** Decide by 2027-02-01 whether to stop collecting or upgrade (document 01, C-02).
- **Databricks token `lambda-bridge` expires 2027-03-28:** create a new token, update the SSM parameter, then revoke
  the old token. No redeploy is needed: on a 401 the function re-reads the parameter.
- **Manual deployment:** code is pasted into the console, so it can drift from `main`. Check the function description
  against the latest commit that changed `ingestion/`.
- **Overwritten volume files:** if the bridge repairs a damaged copy, Auto Loader does not reprocess it by default;
  reprocess that file manually.
- **Inactive NHTSA credentials:** the access key of `nhtsa-pipeline-service` was deactivated on 2026-12-25; delete the
  key and the user after 2027-01-08 if nothing has needed it.
