# Legal, Licensing, and Open-Core Readiness Checklist

Internal checklist for maintaining clean IP, open-core boundaries, and investor
due-diligence readiness as LynxDB evolves toward Enterprise and BYOC offerings.

> This document summarizes engineering and startup best practices. Have startup
> IP counsel review final corporate agreements, CLA terms, and commercial
> licenses before fundraising or enterprise sales.

## 1. License Strategy and Open-Core Boundary

- **Core repository (`lynxbase/lynxdb`)**: stays under **Apache License 2.0**
  ([LICENSE](../LICENSE)). Do not relicense the core repo to BSL/AGPL; Apache
  2.0 allows zero-friction adoption and permits commercial derivatives under
  Section 4.
- **Enterprise and BYOC code**: lives in separate private repositories
  (`lynxbase/lynxdb-enterprise`, `lynxbase/lynxdb-cloud`) under a commercial
  license, importing `github.com/lynxbase/lynxdb` as a standard Go module.
- **Go module boundary rule**: extension interfaces and shared types required
  by Enterprise (`RangeSource` / block cache, `QueryExecutor` / planner hooks,
  `Authenticator` / `PolicyResolver` wired into `pkg/query/restrict.go`, and
  `pkg/api/rest` server options) belong in `pkg/`, never in `internal/`.

### Feature Boundary (Buyer-Based Open Core)

| Area | Open Source (`lynxdb`, Apache 2.0) | Commercial (`lynxdb-enterprise` / `lynxdb-cloud`) |
| --- | --- | --- |
| Core engine | Single-node binary, CLI/pipe mode, `pkg/colstore`, `LXPT`, `pkg/ir`, PPL/SQL, spill-to-disk | Imports core module |
| Ingest | NDJSON, ES `_bulk`, Splunk HEC, OTLP Logs/Traces, Syslog, Parquet ingest/export, S3 load | Multi-writer HA ingest, S3 WAL, advanced PII redaction pipelines |
| S3 & scale | Single-node S3 storage + local cache | Multi-node stateless query scaling (scatter-gather/shuffle), distributed compaction, Sidecar Search Index over external Parquet/Iceberg buckets |
| Governance | API keys, TLS, `pkg/query/restrict.go` policy hooks | SSO (OIDC/SAML), SCIM, RBAC mapped to row/field policies, query audit logs, KMS/BYOK encryption, per-tenant quotas, GDPR delete workflows |
| Operations | Built-in search UI, Prometheus `/metrics`, Grafana plugin, MCP server | Managed BYOC Control Plane (AWS/GCP/Azure orchestration, autoscaling, billing, SLA) |

## 2. Repository Controls (Implemented in This Repo)

- [x] Apache 2.0 license retained in [LICENSE](../LICENSE)
- [x] Attribution file added in [NOTICE](../NOTICE)
- [x] Brand protection policy added in [TRADEMARK.md](../TRADEMARK.md)
- [x] Individual/Entity CLA added in [CLA.md](../CLA.md)
- [x] CLA Assistant GitHub Action configured in [.github/workflows/cla.yml](../.github/workflows/cla.yml) with empty [signatures/cla.json](../signatures/cla.json) (all external contributors, including prior contributors, must sign on their next PR; maintainer handle and verified `@eorlov.org` / `@lynxdb.org` emails are allowlisted)
- [x] CLA and license requirements documented in [CONTRIBUTING.md](../CONTRIBUTING.md)
- [x] Automated Go dependency license check (`mise run lint:licenses`) wired into `mise run lint` to block GPL/AGPL/LGPL/SSPL/BSL dependencies

## 3. Corporate & Pre-Fundraising Legal Checklist (Action Required)

- [ ] **Incorporate legal entity** (for example, Delaware C-Corp for US/global VC)
- [ ] **Execute IP Assignment Agreement**: transfer all pre-incorporation rights to the LynxDB codebase, `lynxdb.org` domains, `lynxbase` GitHub organization, benchmarks, and the LynxDB brand from Evgenii Orlov to the company
- [ ] **Execute PIIAA / CIIA** with every co-founder, employee, and contractor before they commit code
- [ ] **Verify employer IP clean-room status**: confirm no LynxDB code was authored on employer hardware or falls under any employment IP clause; obtain a written IP waiver if any ambiguity exists
- [ ] **Update legal owner strings after incorporation**: replace `Evgenii Orlov` with the company's legal name in `NOTICE`, `TRADEMARK.md`, and `CLA.md`
- [ ] **Enable CLA check as a required status check** in GitHub branch rulesets (`Branches`) once `.github/workflows/cla.yml` merges to `main`
- [ ] **File trademark application** for "LynxDB" (US Classes 9 and 42) when budget allows
- [ ] **Draft commercial legal templates** with counsel: Enterprise EULA / subscription agreement, BYOC Master Services Agreement (MSA), and Data Processing Addendum (DPA)
- [ ] **Prepare diligence data room note on pre-CLA commits** (see Section 4)

## 4. Pre-CLA External Contributions Record

Before CLA enforcement was enabled, 6 external contributors authored 12 commits
merged under Apache 2.0 (Section 5 of Apache 2.0 grants a perpetual,
irrevocable copyright and patent license under Apache 2.0):

| Author | Commits | Primary Areas |
| --- | --- | --- |
| Jay | 4 | Data directory lock (`#356`), float formatting (`#355`), time-bucket formatting (`#357`), >4 GiB string offsets (`#258`) |
| Arsalan Khan | 2 | Batched Splunk HEC streaming (`#353`), numeric `_time` merge fix (`#354`) |
| Kush Choudhary | 2 | TSV quoting (`#381`), CSV UTF-8 BOM (`#379`) |
| Jah-yee | 2 | Config env var consolidation (`pkg/config/constants.go`, `entries.go`, `load.go`) |
| Floze | 1 | Kubernetes audit log guide (`docs/site/docs/guides/kubernetes-audit-logs.md`) |
| Penty-d | 1 | Track `internal/webui/dist/.gitkeep` for `go install` |

Because the core repository remains Apache 2.0 and commercial features live in
separate modules, these commits do not block commercial derivatives or
fundraising. Keep this record for investor due diligence; if a future relicense
of the core repository were ever desired, those 6 authors would need to sign the
CLA retroactively or those commits would need to be cleanly reimplemented.
