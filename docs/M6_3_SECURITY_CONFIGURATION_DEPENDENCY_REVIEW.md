# ConferenceProFlow — Security, Configuration & Dependency Review (M6.3)

**Baseline:** `b5aa00a0a0d0913130133db29778fe13d20d5277` (M6.2 merge, PR #68).  
**Date:** 2026-12-03.  
**Status:** M6.3A local audit and M6.3B targeted CI hardening completed locally; M6.3C pull request CI validation pending.

## 1. Scope and evidence

This review builds on [M3.6 configuration and security hygiene](CONFIGURATION_SECURITY_REVIEW.md), [M5.6 Kubernetes operations](M5_6_KUBERNETES_RUNBOOK.md) and [M6.1 release readiness](M6_1_RELEASE_READINESS_REVIEW.md). It focuses on NFR-007 in the Project Charter and changes relevant to the portfolio release, rather than a new production security architecture.

Configuration and application entry points, project references, Dockerfiles and Compose/Kubernetes manifests were inspected in the archived M5.6 revision `f57c03d3500ab797334a96815f310d71ec05c758`. The GitHub comparison to the M6.2 merge confirms that those files were unchanged; the current CI workflow was inspected directly at the M6.2 merge. This is a targeted static review, not a penetration test, exhaustive secret scan, or a full audit of third-party packages and container images.

## 2. Initial findings and dispositions

| ID | Area | Observed evidence | Disposition |
|---|---|---|---|
| SEC-01 | NuGet | Eight solution projects target net10.0; project references declare package versions. The current transitive dependency graph and advisory data are not contained in the archive. | Run a current vulnerability audit of the restored solution; assess findings before updating versions. |
| SEC-02 | Secret hygiene | Root `.env.example` contains blank password placeholders. `.gitignore` excludes `.env` and `.env.*` with an exception for the example. `.dockerignore` excludes common local configuration and credential artifacts. Kubernetes applications use `secretKeyRef`. | Confirm actual `.env` is ignored and not tracked; no secret values in evidence. Existing secrets/history are not certified by these checks. |
| SEC-03 | Local network exposure | Compose host mappings bind SQL, RabbitMQ, Kafka, Jaeger, Prometheus and Grafana to `127.0.0.1`. Kubernetes externally accessible application endpoints are documented through local port forwarding to ClusterIP services. | Retain the local-only boundary. ClusterIP is not network isolation between pods, and port forwarding is not authentication. |
| SEC-04 | Application API | Registration maps business endpoints without authentication or authorization. OpenAPI is development-only. `/health` is registered without dependency-specific checks. | Existing release boundary: local trusted demo only. NFR-007 remains partially satisfied; do not imply protected public endpoints or dependency readiness. |
| SEC-05 | Runtime identity | Three application Dockerfiles use multi-stage builds and `USER $APP_UID`; application Deployments specify `runAsNonRoot`, disable privilege escalation and service-account token automount, and drop all capabilities. | Positive application-container controls; do not extrapolate to broker hardening or full Pod Security compliance. |
| SEC-06 | Configuration safeguards | Allocation requires a connection string, Registration checks its connection string on DbContext configuration, and Analytics validates enabled consumer options and enforces separate replay database/group configuration. | Preserve tested safeguards; avoid treating `/health` as configuration or downstream readiness certification. |
| SEC-07 | CI supply chain | Current workflow declares `permissions: contents: read`; checkout, setup-dotnet and upload-artifact use major-version tags. No workflow step needs to push source. | Disable persisted checkout credentials and explicitly enforce NuGet audit policy during CI restore. Major tags are mutable; immutable action pins remain a separate hardening decision. |
| SEC-08 | Transport and data | Local SQL uses `sa` and trusted development certificates; Kafka uses PLAINTEXT; RabbitMQ local credentials and Kubernetes Secrets do not provide production identity, encryption-at-rest or managed secret rotation. | Document accepted local-demo constraints, use synthetic participant data, and do not expose externally. |
| SEC-09 | Logging and reports | Source checks found configuration-based RabbitMQ password assignments rather than literal application passwords in those assignments. Replay safety avoids echoing invalid connection strings. M6.2 publishes TRX reports. | Do not upload logs containing real credentials or personal data. This limited inspection is not proof that every log path is safe. |

## 3. Local verification (no credentials)

Run from the repository root. Do not start Kubernetes workloads or Compose services for these checks.

```powershell
git check-ignore -v .env
```

```powershell
git ls-files | Where-Object { $_ -match '(^|/)(\.env($|\.)|secrets\.json$)|\.(pfx|p12|pem|key)$' -and $_ -notmatch '(^|/)\.env\.example$' }
```

Expected: `.env` matches an ignore rule, and the tracked-filename check produces no results. An unexpected filename requires investigation; it is not automatically proof of a secret leak. Do not print file contents. If a real secret was committed, revoke or rotate it before cleanup.

If the existing local `.env` is present, validate Compose interpolation without exposing resolved configuration:

```powershell
docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka config --quiet
```

Run the dependency audit with the .NET 10 SDK. This command can restore dependencies but does not intentionally update project package references, build applications, launch containers or run tests.

```powershell
dotnet package list --project ConferenceProFlow.slnx --include-transitive --vulnerable
```

Include all eight solution projects and record any advisory warnings or unavailable audit-source warnings. NU1900 and NU1905 indicate audit data problems, not a clean result. A report without known advisories is scoped to the resolved NuGet graph and available advisory data on that date. It does not cover OS or native libraries in container images, GitHub Actions, the SDK/runtime itself, or separately installed tools. The standalone TraceProbe project has no PackageReference entries in this baseline; the local dotnet-ef tool is declared separately in `dotnet-tools.json`.

## 4. M6.3A — Local evidence (3 December 2026)

The developer supplied terminal screenshots (352–354) after executing the documented checks. The NuGet command completed and reported `has no vulnerable packages given the current sources` for all eight solution projects (three application projects and five test projects), with transitive dependencies included. The visible output lists nuget.org and the local Microsoft SDK package source. No vulnerability or audit-source warning is visible in the supplied output. This is a point-in-time result for the resolved graph and available advisory data, not a guarantee of absence of vulnerabilities.

The `.env` ignore rule was confirmed by `git check-ignore -v .env`. The tracked-filename filter returned no matching files. The quiet Compose validation and `git diff --check` returned to the prompt with no visible errors. Git status listed only the intended solution and review document changes on `chore/security-dependency-review`.

No dependency upgrade is indicated by the observed audit. No application, database, broker, container image or Kubernetes change is necessary for the findings addressed in this phase.

## 5. M6.3B — Targeted CI security hardening

The existing workflow already restricts permissions to `contents: read`. Set `persist-credentials: false` on the checkout action because subsequent steps do not need authenticated Git operations. This prevents checkout from persisting the Git credential for later Git commands; it does not eliminate all runner or token-related risk.

Explicitly enable NuGet Audit during the existing restore step, include transitive dependencies, and report advisories at every severity. Treat NU1903 (high), NU1904 (critical), NU1900 (audit retrieval failure) and NU1905 (configured audit source without advisory data) as errors. NU1901 and NU1902 remain visible warnings under this policy and require review; they are not suppressed. This severity threshold is a project-specific release decision, not a universal security standard. An audit-source failure must be investigated rather than bypassed to obtain a green build. The current workflow remains unchanged apart from the checkout and restore steps; all five test projects remain unchanged.

Run the matching strict restore locally from the repository root, forcing reevaluation of restore inputs:

```powershell
dotnet restore ConferenceProFlow.slnx --force -p:NuGetAudit=true -p:NuGetAuditMode=all -p:NuGetAuditLevel=low '-warnaserror:NU1900,NU1903,NU1904,NU1905'
```

This does not intentionally change dependency versions in project files. Restore can resolve dependencies and use cached advisory data. The developer reported successful execution of this strict restore and the final Git checks on 3 December 2026 after applying the workflow and documentation changes. The restore output was not separately captured; this result is based on the developer confirmation. No local integration-test rerun is required for these workflow-only changes; the PR must execute the full test suite and retain the M6.2 reporting checks. The matching CI restore must also succeed on the hosted runner, where the package-source configuration and advisory cache may differ from the local environment.

## 6. Evidence and release disposition

| Verification | Status |
|---|---|
| Current M6.2 baseline identified | Complete |
| Targeted configuration and deployment review | Complete |
| Local secret filename checks | No matching tracked filenames; `.env` ignored |
| Local Compose configuration validation | No errors visible |
| Direct/transitive NuGet advisory report | No known vulnerable packages reported across eight solution projects on 2026-12-03 |
| Targeted CI hardening | Applied locally; strict restore and Git checks reported successful by the developer |
| Previous M6.2 regression on master | Run #63 completed successfully before M6.3 changes |
| Full CI regression and security gate | Pending M6.3 PR; require successful audited restore, all 424 tests and five TRX reports |

NFR-007 remains partially satisfied for a local trusted demo. No claim is made about absence of vulnerabilities in Git history, local credentials, Docker images or external infrastructure. Authentication, authorization, production TLS, managed secrets, immutable action and image pins, and comprehensive image/history scanning remain outside this targeted review. The standalone TraceProbe has no NuGet PackageReference entries and is outside the solution audit; the separately installed SDK, dotnet tools, frameworks and native libraries are not certified by the audit.

## 7. M6.3C — Release acceptance criteria

- [x] Local dependency audit and credential filename checks completed.
- [x] Checkout credential persistence disabled and explicit NuGet audit policy applied to the CI workflow locally.
- [x] Matching strict local restore and Git checks reported successful.
- [ ] GitHub Actions executes the audited restore successfully, with no unresolved audit-source errors or high/critical advisories under the selected policy.
- [ ] All 424 automated tests pass, all five TRX reports are generated, and the report artifact and summary steps succeed.
- [ ] Review and merge the pull request; close the related issue.

The unchecked items are intentionally pending remote verification. The local success result does not establish how the workflow behaves when a new advisory or unavailable audit source is encountered; no vulnerable package was deliberately introduced to test the failure path. The current policy allows low and moderate advisories to remain visible as warnings, subject to review. It does not certify production security.

## 8. References

- [Project Charter](PROJECT_CHARTER.md)
- [Earlier configuration and security review](CONFIGURATION_SECURITY_REVIEW.md)
- [Kubernetes runbook](M5_6_KUBERNETES_RUNBOOK.md)
- [Release readiness review](M6_1_RELEASE_READINESS_REVIEW.md)
- [Current CI workflow](../.github/workflows/dotnet-ci.yml)
- [M6.3 tracking issue #69](https://github.com/AlanRacic/ConferenceProFlow/issues/69)
- [Previous master CI run #63](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47097586366)
- [Microsoft NuGet Audit guidance](https://learn.microsoft.com/en-us/nuget/concepts/auditing-packages)
- [Microsoft dotnet package list reference](https://learn.microsoft.com/en-us/dotnet/core/tools/dotnet-package-list)
- [MSBuild command-line warning policy](https://learn.microsoft.com/en-us/visualstudio/msbuild/msbuild-command-line-reference)
- [GitHub checkout configuration](https://github.com/actions/checkout)
