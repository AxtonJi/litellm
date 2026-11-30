# Build & Publish `litellm-proxy-extras`

This runbook covers building and publishing a new version of the `litellm-proxy-extras` PyPI package. For use by litellm engineers only.

## Prerequisites

- All `schema.prisma` files are in sync (see [migration_runbook.md](./migration_runbook.md) Step 0)
- Migration has been generated and committed
- You are in the `litellm/proxy-extras/` directory

## Step 1: Bump the Version

### Option A: Automatic Version Bump (Recommended)

Use commitizen to automatically bump the version across all files:

```bash
cd litellm/proxy-extras
cz bump --increment patch
```

This will automatically:
- Bump the version in `pyproject.toml` (both `[project].version` and `[tool.commitizen].version`)
- Update the version in the repository root `pyproject.toml`
- Create a git commit with the version bump

Continue with the release build.

### Option B: Manual Version Bump

Update the version in `pyproject.toml`:

```bash
cd litellm/proxy-extras

# Check current version
grep 'version' pyproject.toml
```

Edit `pyproject.toml` and bump the version (both `[project].version` and `[tool.commitizen].version`).

#### Step 2: Update Version in the Root Package Metadata (Manual Only)

After bumping the version in `litellm/proxy-extras/pyproject.toml`, you **must** also update the version reference in the root `pyproject.toml`:

| File | Line to update |
|------|---------------|
| `pyproject.toml` (root) | `litellm-proxy-extras==X.Y.Z` in `[project.optional-dependencies].proxy` |

```bash
# From the repo root — replace OLD with NEW version
sed -i '' 's/litellm-proxy-extras==OLD/litellm-proxy-extras==NEW/' pyproject.toml
```

> **Do NOT skip this step.** The main `litellm` package pins the extras version — if you don't update these, users will install the old version.

## Build the release distributions

After pushing the version bump, run the **Build proxy extras distributions** workflow for that release commit. It builds and imports Linux wheels for glibc and musl on x86-64 and ARM64, macOS wheels for Intel and Apple Silicon, and a Windows x64 wheel. It also builds and installs the source distribution on Python 3.9.

Download all eight artifacts from the successful run into a fresh directory. From the repository root, run the following commands with the workflow run ID.

```bash
out=$(mktemp -d)
gh run download "$RUN_ID" --pattern 'proxy-extras-*' --dir "$out"
uv tool run --from 'twine==6.2.0' twine check "$out"/*/*
uv tool run --from 'twine==6.2.0' twine upload "$out"/*/*
```

Use `__token__` as the PyPI username and your API token as the password.
