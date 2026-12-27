# AWS ingestion: position poller

Record of the AWS resources behind the position poller (document 02, §2; ADR-0003), created in the console
on 2026-12-27. Region: **Asia Pacific (Mumbai) `ap-south-1`**. Every resource is tagged `project = delhi-bus-lakehouse`.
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

## What the poller writes

```
raw/vehicle_positions/dt=YYYY-MM-DD/vp_YYYYMMDDTHHMMSS.pb    snapshot, unchanged
raw/poll_log/dt=YYYY-MM-DD/poll_YYYYMMDDTHHMMSS.json         one JSON line per attempt
```

The Lambda does not decode protobuf. `entity_count` and `feed_ts` of the poll log (document 03, §3.6) are filled in
bronze, where the parser can be fixed and data reprocessed.

## Changing the code

1. Edit `ingestion/lambda/lambda_function.py` and run `python tests/test_lambda_poller.py` (needs `requirements-dev.txt`).
2. Merge through a pull request.
3. Paste the merged file into the Lambda console and **Deploy**, so the deployed code always matches `main`.
4. Run the `manual` test event once and check the two new S3 objects.

## Known gaps

- **Alarm test:** CloudShell was unavailable (account verification), so the alarms could not be forced into ALARM
  with `aws cloudwatch set-alarm-state`. The SNS email path was tested by publishing a message. Force-test both
  alarms once CloudShell works.
- **Partial failures** (some polls failing, not most) do not trigger an alarm; they are caught next day by DQ-01.
- **Free plan ends 2027-02-10.** Decide by 2027-02-01 whether to stop collecting or upgrade (document 01, C-02).
- **Inactive NHTSA credentials:** the access key of `nhtsa-pipeline-service` was deactivated on 2026-12-25; delete the
  key and the user after 2027-01-08 if nothing has needed it.
