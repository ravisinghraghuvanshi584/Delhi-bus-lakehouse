# ADR-0009: Run the bridge as an AWS Lambda function on an hourly schedule

- **Status:** Accepted
- **Date:** 2026-12-28
- **Supersedes:** [ADR-0007](0007-oidc-for-bridge-aws-access.md)
- **Related:** [02 · Architecture §2, §4, §5, §6](../design/02_architecture.md), [infra/aws/README.md](../../infra/aws/README.md), C-01, C-03, NFR-07, NFR-08, M2

## Context
The bridge copies new raw files from S3 into the Databricks volume, because Free Edition cannot read S3 (C-03).
It first ran as a GitHub Actions workflow on a cron schedule, authenticating to AWS with OIDC (ADR-0007).

GitHub does not guarantee scheduled runs. On the first night (2026-12-27/28) only 2 of about 10 hourly runs
happened, about 4 hours apart. After the schedule was raised to three times an hour, no scheduled run started
for the whole morning of 2026-12-28; the last run was a manual one at 10:29 IST. No data was lost, because the
bridge looks back 26 hours and S3 keeps files for 14 days, but the gaps had to be backfilled by hand and silver
freshness (M2) could not be promised.

The bridge also depended on two systems for one job: the schedule and the code ran in GitHub, the data and the
credentials lived in AWS, connected by an OIDC provider, a role trust policy and three GitHub secrets.

## Options considered
1. **Keep GitHub Actions and run it more often.** No new infrastructure, but more frequent schedules are skipped
   the same way; nothing makes a run happen on time.
2. **EventBridge triggers the GitHub workflow through GitHub's API.** Reliable timing, but adds a GitHub token
   stored in AWS and keeps two systems and two sets of credentials for one job.
3. **A Databricks job reads S3.** Not possible on Free Edition (C-03), and it would need AWS keys inside Databricks.
4. **S3 event notifications invoke a Lambda for every new file.** Lowest latency, but about 2,900 invocations a day
   for data that is consumed hourly, and harder backfills.
5. **A Lambda function on an hourly EventBridge schedule.** Same platform, schedule type and alarms as the poller.

## Decision
Use option 5. The function `delhi-bus-bridge` (Python 3.12, arm64, 256 MB, timeout 10 minutes) runs at minute 7 of
every hour from EventBridge Scheduler (Asia/Kolkata, flexible window off, retries off).

- **Same copy logic.** `s3_to_volume.bridge()` is unchanged in what it decides: look back 26 hours, copy files missing
  from the volume, repair files whose size differs, never write or delete in S3.
- **No dependency packaging.** The Databricks SDK is replaced by `databricks_files.FilesClient`, a small
  standard-library client for the Files API with the same three methods, so `bridge()` did not change.
- **Parallel copies.** Up to 8 files are copied at once (`COPY_WORKERS`, 1 to 16). The time is network latency,
  not CPU, so threads fit; the counts are kept in the main thread.
- **Time budget.** No new copy starts with less than a minute before the timeout; the rest is reported as
  `deferred` and the next run continues, because copying is idempotent.
- **Credentials.** The Databricks token lives in SSM Parameter Store (`/delhi-bus/databricks-token`, SecureString)
  and is used by the bridge only. AWS access comes from the function's execution role. No credential is shared
  with GitHub.
- **Retries.** Asynchronous invocation retries are 0. The next hourly run, with its 26-hour lookback, is the retry;
  platform retries would only overlap runs and multiply error counts.
- **Alarms** (SNS email): no invocations in 2 consecutive hours (missing data = breaching), and errors in
  2 consecutive hours (missing data = not breaching).

## Evidence (2026-12-28)
| Run | Lookback | Listed | Present | Copied | Failed | Duration |
|---|---|---|---|---|---|---|
| Manual, copies one at a time | 3 h | 366 | 82 | 284 | 0 | ~488 s (~1.7 s a file) |
| Manual, 8 in parallel | 3 h | 360 | 166 | 194 | 0 | 47.9 s (~0.25 s a file) |
| Manual, repeated 6 minutes later | 3 h | 360 | 348 | 12 (new since the last run) | 0 | 8.7 s |
| First scheduled run, 15:07 IST | 26 h | 2,412 | 2,348 | 64 | 0 | 21.9 s, 115 MB memory |
| Second scheduled run, 16:07 IST (a full hour of files) | 26 h | 2,532 | 2,412 | 120 | 0 | 35.3 s |

After the first scheduled run, `present + copied = listed` over the whole lookback: every file the poller had written
was in the volume, so the gaps from the GitHub period were closed.

## Consequences
- **Positive:** runs start on time; all ingestion runs on one platform with one place for logs and alarms; the
  OIDC provider, the GitHub role and the GitHub secrets are gone, so nothing outside AWS can assume a role in the
  account; no third-party packages in the function; cost stays at USD 0 (about 6,500 GB-s a month against the
  400,000 GB-s free tier; 4 of the 10 free CloudWatch alarms).
- **Negative:** code is deployed by pasting the merged files into the Lambda console, as for the poller, so the
  deployed code can drift from `main`; the function description records the commit it runs. The Databricks token
  is renewed by hand in SSM every 90 days. A backlog of more than about 15 hours takes more than one run.
- **Follow-ups:** renew the token before 2027-03-28; force-test both bridge alarms when CloudShell is available;
  automate deployment if the manual paste ever causes drift.

## Retired with this decision
GitHub workflow `.github/workflows/bridge.yml`; IAM role `delhi-bus-bridge-role` and policy `delhi-bus-bridge-policy`
(`infra/aws/bridge-policy.json`); IAM OIDC provider `token.actions.githubusercontent.com`; GitHub secrets
`AWS_ROLE_ARN`, `DATABRICKS_HOST`, `DATABRICKS_TOKEN`; Databricks token `github-actions-bridge` (revoked).
