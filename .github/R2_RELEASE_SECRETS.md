# GitHub Actions secrets for Cloudflare R2 (install CDN + sccache)

Add these repository secrets on **sounding-works/manifold** (Settings → Secrets and variables → Actions).
R2 buckets are ops Terraform in skipprd/cloud `infra/cloudflare/skippr-web/manifold-soundingworks.tf` (`manifold-web-*`). MUST NOT `mfd-web-*`. MUST NOT create buckets via the Cloudflare API.

| Secret | Value | Notes |
|--------|-------|-------|
| `R2_ACCOUNT_ID` | Cloudflare account ID | Same as `CLOUDFLARE_ACCOUNT_ID` in `cloud/.env` |
| `R2_ACCESS_KEY_ID` | R2 S3 API access key | Same as `OBJECTS_ACCESS_KEY_ID` |
| `R2_SECRET_ACCESS_KEY` | R2 S3 API secret | Same as `OBJECTS_SECRET_ACCESS_KEY` |

Endpoint used by CI: `https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com`

| Bucket | Role |
|--------|------|
| `manifold-web-install` | Public install + releases (`install.manifold.soundingworks.uk`) |
| `manifold-web-rust-cache` | Private sccache (compile cache). Not GitHub Actions cache. |
| `manifold-e2e-sample-data` | Private S3 ingest/copy fixtures for GitHub Actions. **MUST NOT** `mfd-e2e-sample-data`. |
| `manifold-e2e-sample-data-output` | Private S3 sink/output for GitHub Actions. **MUST NOT** `mfd-e2e-sample-data-output`. |

Do not use `Swatinem/rust-cache` or `actions/cache`. Intra-run GitHub artifacts (host + plugin binaries, wheels, perf reports) expire in one day. Delete leftover Actions caches under repo Settings → Actions → Caches so they stop accruing GB-hours.

Token permission: **Object Read & Write** on the install, rust-cache, and e2e buckets (or account-wide).

This 15.12.1 pipeline does not use AWS CodeArtifact, ECR, or AWS S3. The AWS CLI talks to the R2 S3 API only.
