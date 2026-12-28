# ADR-0007: Authenticate the bridge to AWS with OIDC instead of stored keys

- **Status:** Superseded by [ADR-0009](0009-bridge-on-aws-lambda.md) on 2026-12-28
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §6](../design/02_architecture.md), NFR-07, NFR-08

## Context
The GitHub Actions bridge must read raw files from S3. The repository is public, so any leaked long-lived
credential would be a serious risk.

## Options considered
1. **Long-lived AWS access keys in GitHub secrets**: simple, but valid until manually rotated; a leak stays exploitable.
2. **OIDC federation**: GitHub issues a short-lived identity token per run; AWS exchanges it for temporary
   credentials of a role that trusts only this repository.

## Decision
Use OIDC: the bridge assumes a read-only IAM role, trusted only for this repository's workflow on the main branch.

## Consequences
- **Positive:** no long-lived AWS secrets stored anywhere; credentials expire within an hour; least privilege (read `raw/` only).
- **Negative:** slightly more setup (identity provider and role trust policy in AWS).
- **Follow-ups:** configure the OIDC provider and role during the build phase; restrict trust to the repository and branch.