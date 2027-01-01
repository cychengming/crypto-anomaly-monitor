# Crypto Anomaly Monitor — Agent Rules

## Workspace Boundary & Secrets Hygiene
- Operate strictly inside this repository (`crypto-anomaly-monitor`).
- Never inspect, modify, start, or stop files, configs, or Docker containers belonging to sibling projects unless explicitly requested.
- Never read, print, or commit `.env` secrets, GCP service-account keys, database credentials, or InfluxDB/webhook tokens. Keep placeholder dev credentials out of production deployments without explicit warnings.

## Flink & Streaming HA Invariants
- **Strict Flink POJOs (`pipeline.generic-types=false`):** Every event, state, and accumulator crossing Flink streams, `OutputTag`s, or keyed/operator state must be a plain Java POJO (public no-arg constructor, getters/setters for all fields) — never a Java `record` or Kryo fallback type. Add round-trip coverage in `AggTradeEventSerializationTest` when introducing a new stream/state POJO. Local/config helper `record`s that never cross Flink streams or state are allowed.
- **Transient Operator Resources:** Native engines and external clients (`OrtEnvironment`, `OrtSession`, `Jedis`, `Connection`, `ObjectMapper`) held on `Serializable` Flink operators must be `transient` fields initialized inside `open()` and closed in `close()`. Fields inside a non-`Serializable` helper class are compliant when the enclosing operator holds that helper in a `transient` field. Never close the JVM-wide `OrtEnvironment.getEnvironment()` singleton inside `close()`.
- **Preserve Active-Active HA Contracts:** Do not weaken Flink `aggTradeId` deduplication, `risk-gateway`'s atomic Redis Lua OMS reservation/cancel semantics, or fail-loud synchronous `acks=all` publishing on critical `simulated-fills` and `risk-commands` events.

## ML / ONNX Guardrails
- **Python Environment:** Use `uv` (`uv run --project ml ...`) with Python >= 3.10 and `ml/pyproject.toml`; keep `ml/.venv/` git-ignored.
- **Cross-Runtime Compatibility:** Pin exported `.onnx` models to `ir_version <= 9` and `ai.onnx.ml` opset `3`, pair every `.onnx` binary with its `.json` metadata file, validate exact 7-feature ordering and `[-1, 7]` input shape at Flink startup, and keep Python-vs-Java ONNX Runtime golden-vector parity within `1e-5`.
- **Python Trainer CLI Path Sanitization (`ml/*.py`, `pythonsecurity:S8707`):** Strictly validate CLI path/version arguments in Python training/export scripts (regex allowlist + resolved-path prefix checks confined to the intended base directory) before writing files or invoking ONNX Runtime.

## Kubernetes & GKE Guardrails
- **Container & KRaft Safety:** Keep `enableServiceLinks: false` on app/Flink/Kafka pod specs to avoid Kubernetes `<SVC>_PORT` environment variable collisions. Keep `podManagementPolicy: Parallel` and `publishNotReadyAddresses: true` on multi-broker KRaft Kafka `StatefulSet`s.
- **Cost & Lifecycle Discipline:** Whenever adding `PodDisruptionBudget`s or external LoadBalancer `Ingress`es, keep `.github/workflows/gke-power.yml` deleting them before `stop` (`--num-nodes=0`) and restoring PDBs on `start` so cluster shutdown never stalls.
- **Validation:** Validate any modified Kubernetes manifests or GitHub workflows with YAML parsing and `bash -n` on shell scripts before pushing.

## Commits, Pull Requests & CI Monitoring
- **Never commit/push new work directly to `main`:** Develop every change on a dedicated feature branch (e.g., `feat/...`, `fix/...`, `docs/...`, `infra/...`) and merge to `main` via Pull Request.
- **Conventional Commits:** Always format commit messages and PR titles as `<type>(<optional-scope>): <short imperative summary>` (`feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `ci`, `chore`). Never use bare/unprefixed titles.
- **PowerShell-Safe PR Bodies:** When running `gh pr create` or `gh pr edit` on Windows PowerShell with Markdown backticks, never pass `--body "..."` with escaped backticks. Always pipe a single-quoted here-string (`@' ... '@ | gh pr create ... --body-file -`).
- **Proactive CI & SonarCloud Monitoring:** After creating a PR or pushing commits to an open PR branch, always monitor checks (`gh pr checks <pr> --watch`) until every check (`CI / build-and-test`, `SonarCloud Code Analysis`, etc.) finishes. If any check fails, inspect the logs/SonarCloud issues, fix them cleanly on the PR branch, re-verify locally, and re-monitor until green. Do not merge PRs automatically unless explicitly asked.

## Regression Testing & Agent Discipline
- **Red -> Green Bug Fixes:** Reproduce bugs with a failing unit, operator-harness, or MiniCluster test before fixing production code.
- **No Silent Test Weakening:** Never delete `@Test` methods, add bare `@Disabled` annotations, or relax assertions solely to pass CI. Document any intentional behavioral test updates clearly in the PR description.
- **Bounded Self-Repair:** Cap autonomous fix-and-retest retries on the same failure at 3 attempts; report the root cause if blocked beyond that.
- **Keep GKE Cluster Safe:** Do not resize, delete, or redeploy the live GKE cluster without explicit user confirmation.
