# Continuous integration

Workflow: `.github/workflows/ci.yml`.

- Triggers: pushes and pull requests for `main` and `dev`, plus manual dispatch.
- Platforms: `windows-latest`, `ubuntu-latest`, and `macos-latest`.
- Toolchains: current Node.js LTS plus latest stable Go and Python 3.
- Gates: clean install, typecheck, build, package-content dry run, 25 engine
  cases, and real Go interop.
- Spec pin: `45729f1075ec5afcd9fd811db944385d6672eec3`; changing it requires an explicit
  reviewed workflow edit.
- Cache: disabled until run timings demonstrate a useful target.
- Timeout: 10 minutes for spec validation and 30 minutes per platform cell.
- Artifacts: package manifest, per-case report, logs, cleanup diagnostics,
  toolchain versions, and repository commits, retained for 14 days.

Local equivalent from the directory containing all repositories:

```powershell
npm --prefix yuumi-ts ci
npm --prefix yuumi-ts run typecheck
npm --prefix yuumi-ts run build
npm --prefix yuumi-ts pack --dry-run --json
python yuumi-spec/conformance/harness.py --repositories-root . --spec-sha 45729f1075ec5afcd9fd811db944385d6672eec3 --platform windows --sdk typescript --stage all --output-dir artifacts/typescript
```

The runtime dependency remains only `@msgpack/msgpack`; CI tooling adds no
runtime package. Tokens remain in child-process environments and are not logged.
