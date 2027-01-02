# PR Auto-Approve & Auto-Merge Bot Policy

This document defines the exact fail-closed criteria used by `.github/workflows/pr-auto-merge.yml` (alongside `.github/workflows/test-integrity-check.yml` and `.github/workflows/ai-code-review.yml`) to gate, approve, and squash-merge Pull Requests into `main`.

---

## 1. Trust & Eligibility Pre-Checks (Fail Closed)

Every condition below must hold before automated merge is considered:

- **Same-repo PR only**: `head.repo.full_name == base.repo.full_name` (external fork PRs are never eligible).
- **Target branch**: `base.ref == "main"`.
- **Trusted author allowlist**: `cychengming`, `dependabot[bot]`, `release-please[bot]`.
- **Clean PR state**: Non-draft (`draft == false`), mergeable without conflicts, **up-to-date with `main`** (`behind_by == 0`), zero `do-not-merge` / `wip` labels, zero `CHANGES_REQUESTED` reviews, and zero unresolved human review threads.
- **Dedicated GitHub App authentication**: Uses installation tokens from `PR_MERGE_BOT_APP_ID` + `PR_MERGE_BOT_PRIVATE_KEY` rather than `GITHUB_TOKEN`, enabling legitimate bot approvals under branch protection and triggering post-merge checks cleanly. Without those secrets configured, the bot operates in **read-only gate-checklist mode**.

---

## 2. Risk-Tiered Path Policy

The bot inspects all files changed in `main...HEAD`. If **any** file matches a High-Risk pattern below, the bot **refuses to approve or merge**, applies the `needs-human-review` label, and lists the exact matched files in its sticky PR comment:

| Risk Tier | Protected Paths | Merge Policy |
|---|---|---|
| **High-Risk Infra / Supply Chain** | `.github/workflows/**`, `infra/k8s/**`, `**/Dockerfile*`, `**/pom.xml`, `AGENTS.md`, `ml/pyproject.toml`, `ml/uv.lock` | **Human approval required** |
| **High-Risk Domain Core** | `infra/mysql/**`, `risk-gateway/**/RedisLuaOmsStateStore.java`, `risk-gateway/**/PreTradeRiskEngine.java`, `models/**`, `**/src/main/resources/models/**` | **Human approval required** |
| **Standard Tier** | Application features, Flink operators, unit/harness/MiniCluster tests, docs (outside `AGENTS.md`), Grafana dashboards | **Eligible for bot auto-approve & squash-merge** (if all verification gates pass) |

---

## 3. Hard Verification Gates (All Required on Latest Head SHA)

1. **`CI / build-and-test`**: `mvn -B test` across all 6 modules + Kubernetes YAML / shell validation (`0` failures, `0` errors, `0` skipped).
2. **`SonarCloud Code Analysis`**: Quality Gate passed (`A` rating on New Code Security, Reliability, Maintainability).
3. **`PR Test Integrity Audit` (`Audit test diff for assertion weakening`)**: Zero bare `@Disabled`, zero net `@Test` deletions (unless an explicit human-applied `allow-test-removal` label is present), and warnings on protected test invariants or assertion drops.
4. **Conventional Commit PR Title**: Matches `^(feat|fix|perf|refactor|docs|test|ci|chore)(\([a-z0-9,-]+\))?!?: .+`.
5. **Diff Size Cap**: `<= 800` non-test, non-lockfile changed lines (`*.lock`, `package-lock.json`, `pnpm-lock.yaml`, `yarn.lock`, and `*/src/test/**` excluded so thorough tests and lockfile bumps aren't penalized) and `<= 20` non-lockfile changed files. Larger changes require human review.
6. **Independent `AI Code Review`**: Reviews the PR diff against [AGENTS.md](../AGENTS.md) invariants (strict Flink POJOs, `transient` operator resources, active-active Redis Lua/HA safety, path traversal, K8s guardrails) using automatic 3-tier routing (evaluating `deep` before `light`) and requires `<!-- ai-code-review:pass:<head_sha> -->` (zero `BLOCKER` or `HIGH` findings):
   - **`light`** (`deepseek-flash` + `reasoning_effort: none`): Docs and non-critical JSON-only PRs (excluding critical runtime paths, `AGENTS.md`, `package.json`, `.github/**`, and `infra/k8s/**`).
   - **`standard`** (`deepseek-flash` + `reasoning_effort: low`): Normal code, test, workflow, K8s manifest changes, `AGENTS.md`, or `<= 100`-line critical runtime diffs.
   - **`deep`** (`deepseek-v4-pro` + `reasoning_effort: low`): Changes `> 100` diff lines in critical runtime paths (`flink-job/src/main/**`, `risk-gateway/src/main/**`, `collector/src/main/**`, `common/src/main/**`, `infra/mysql/**`, non-test `ml/*.py`) or any change to `RedisLuaOmsStateStore.java` or `PreTradeRiskEngine.java`.

---

## 4. Merge Execution & Safety Behavior

- **When all 11 criteria pass**: The bot removes `needs-human-review` (if present), posts an updated passing gate checklist, submits an `APPROVE` review as the GitHub App, performs **Squash-and-Merge** using the validated Conventional Commit PR title, and deletes the head branch.
- **When any criterion blocks**: The bot posts or updates a **single sticky Bot Gate Checklist comment** (`<!-- pr-merge-bot-gate -->`) explaining each `PASS`, `BLOCKED`, or `PENDING` gate and applies `needs-human-review` when blocked.
- **No auto-deploy to GKE**: Merging to `main` never runs `.github/workflows/deploy-gke.yml` automatically (stays `workflow_dispatch` / `v*` tags only).

---

## 5. Setup Checklist (GitHub App, Secrets & Branch Protection)

1. **Create a GitHub App** (e.g., `crypto-monitor-merge-bot`) in GitHub Settings → Developer settings → GitHub Apps:
   - Permissions: **Contents: Read & write**, **Pull requests: Read & write**, **Issues: Read & write**, **Checks: Read-only**.
   - Webhook: disabled (not needed).
   - Install the App on `cychengming/crypto-anomaly-monitor`.
2. **Add Repository Secrets** (Settings → Secrets and variables → Actions):
   - `PR_MERGE_BOT_APP_ID` — Numeric App ID.
   - `PR_MERGE_BOT_PRIVATE_KEY` — Downloaded `.pem` private key.
   - `DEEPSEEK_API_KEY` — API key for `.github/workflows/ai-code-review.yml` (auto-tiered: `deepseek-flash` / `none` for docs and non-critical JSON-only PRs, `deepseek-flash` / `low` for standard changes, and `deepseek-v4-pro` / `low` for >100-line critical runtime diffs or core risk-engine files; optionally override via repo variable `AI_REVIEW_EFFORT=none|low|high` or manual `workflow_dispatch` `reasoning_effort` input `auto|none|low|high`).
   - *(Optional Gemini switch)* Set repository variable `AI_REVIEW_PROVIDER=gemini`, add secret `GEMINI_API_KEY`, and optionally set `AI_REVIEW_MODEL=gemini-2.5-pro`.
3. **Configure Branch Protection on `main`**:
   - Require a pull request before merging (`Required approvals: 1`, `Dismiss stale pull request approvals when new commits are pushed`).
   - Require status checks to pass before merging (`Require branches to be up to date before merging`):
     - `build-and-test`
     - `SonarCloud Code Analysis`
     - `Audit test diff for assertion weakening`
     - `AI Code Review`

---

## 6. Verification Drills

- **Negative Test on PR #2 (`docs/agents-rules` modifying `AGENTS.md`)**:
  Once this workflow is on `main`, trigger manually or update PR #2:
  ```bash
  gh workflow run pr-auto-merge.yml --repo cychengming/crypto-anomaly-monitor -f pr_number=2
  ```
  Expected result: CI checks show green, while the bot **blocks auto-merge**, adds `needs-human-review`, and reports `High-risk path touched: AGENTS.md`.
- **Positive Auto-Merge Test**:
  Open a small docs/test PR touching only non-high-risk files (e.g., `docs/smoke-note.md`), wait for all checks + AI review to pass, and confirm the bot approves, squash-merges, and deletes the feature branch automatically.
