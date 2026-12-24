# Model registry

The registry is a git repository that says what a server may run. It has four folders:

| Folder | What it holds | Page |
|---|---|---|
| `models/` | model specs, one TOML per executor | this page |
| `cubes/` | official cubes: DisSCube recipes the server builds | [Official cubes, steps and pipelines](pipelines.md) |
| `steps/` | registered steps: scripts pinned by SHA-256 that prepare files between cube and model | same |
| `pipelines/` | registered pipelines: cube, steps and model in one file | same |

and `allowed_domains.toml`, the hosts cube sources and step files may come from.

## One registry per institution

The platform is not one shared service: each institution runs its own server, and each server follows its own registry. [DisSModel/dissmodel-configs](https://github.com/DisSModel/dissmodel-configs) is the model to start from: the folder layout, the checker (`scripts/check_registry.py`), its CI and a few examples. An institution forks it (for example into its own GitHub organization) and sets the fork in `.env`:

```bash
CONFIGS_REPO=https://github.com/<your organization>/dissmodel-configs.git
CONFIGS_BRANCH=main
```

The code of the platform names no institution. A fork, rather than a copy from a template, keeps receiving the changes of the layout and of the checker from DisSModel, and a good recipe of one institution can go up to the model by pull request and serve the others. Since a cube's id is the SHA-256 of its recipe, the same recipe gives the same cube on every server.

## Asking for a model, a cube or a step

A researcher opens a pull request to the institution's registry with the new spec, recipe, step or pipeline:

1. **Checks.** CI runs `scripts/check_registry.py --validate --fetch-steps`: structure and names, pinned packages, `disscube validate` on each recipe (it downloads nothing), a SHA-256 for every downloaded source and step file, every host in `allowed_domains.toml`, step files that match their SHA-256, and pipelines whose connections point to earlier outputs.
2. **Review.** Whoever runs the server looks at size, sources and use, and merges.
3. **Effect.** `configs-sync` pulls the merge; new models and steps apply to the next request, and the cube worker builds new official cubes by itself.

The merge is the authorization, and the pull request stays as the public record of who asked for what and why. Admin keys only build or delete cubes by hand and force a sync.

## Model specs

A model spec is a TOML file that says which executor to run and with which coefficients, one file per model in `models/`. Keeping them in git means each record can point to the commit that defined the model, and calibrated coefficients are data under version control rather than constants in code.

## Spec format

The [Lab 1 example](https://github.com/DisSModel/dissmodel-platform/blob/main/examples/lucc_continuous_lab1.toml), shortened:

```toml
[model]
# Registration
name             = "lucc_continuous"
class            = "lucc_continuous"       # ExecutorRegistry key = the executor's `name`
executor_module  = "disslucc.executors"    # imported so that the executor registers itself
description      = "LUCC continuous simulation (CLUE-like, linear regression potential)"
dissmodel        = ">=0.6.0,<0.8.0"        # dissmodel versions the model was written for
# package        = "..."                   # only for an executor that is not in the worker image (see below)

# Model fields: passed to the executor
land_use_types   = ["f", "d", "outros"]
complementar_lu  = "f"
cell_area        = 25.0
resolution       = 5000.0

[model.static]
f      = -1
d      = -1
outros = 1

[[model.potential_data]]
lu    = "f"
const = 0.7392
  [model.potential_data.betas]
  assentamen = -0.2193
  uc_us      =  0.1754

# Run values: defaults that a request may override
[model.parameters]
n_steps = 7
```

### Registration keys

| Key | Required | Meaning |
|---|---|---|
| `class` | yes | the `name` of the `ModelExecutor` to run |
| `executor_module` | when the executor is not bundled with the platform | module or package to import; for a package, its direct submodules are imported too |
| `package` | no | pip requirement installed in the worker before the run: `name==1.2.3`, `git+https://...@<commit>`, or a local path (development) |
| `dissmodel` | no | version specifier; a mismatch with the installed `dissmodel` is logged |
| `name`, `description` | no | shown by `GET /models` |
| `output_suffix` | no | extension of `output_path` (default `.tif`) |

Pin `package` to one version (`==` or a full commit hash). A branch name or a range makes the record unable to say which code ran; the platform logs a warning, and the installed version still appears in `metrics['environment']`.

!!! note "`package` cannot change the worker"
    pip runs with a constraints file that pins every distribution already in the worker image. A package may add dependencies, but one that asks for other versions of what is installed (for example `disslucc==0.5.0`, which asks for `dissmodel<0.7.0`) fails the job with pip's explanation instead of downgrading `dissmodel` for every later job. `DISSMODEL_PACKAGE_CONSTRAINTS=0` turns the constraints off. For an executor that is already in the worker image, leave `package` out or pin it to the installed version; the version that ran is recorded in `metrics['environment']`.

## Parameters

The executor reads its configuration from `record.parameters`, built in three layers, each overriding the previous one:

1. every key of `[model]` that is not a registration key or `[model.parameters]` (above: `land_use_types`, `static`, `potential_data`, ...);
2. `[model.parameters]`;
3. the `parameters` of the request.

This is the same merge that `dissmodel`'s command line does with `--toml`, so a spec behaves the same on the platform and in `python -m <executor module> run --toml ...`.

Values that change per run without changing the model (number of steps, an input-specific path such as `demand_csv`) go in the request. Calibrated coefficients go in the spec: a run that overrides them in the request is recorded, but the commit no longer describes the model that ran.

## Synchronisation

The `configs-sync` container (`services/configs-sync/sync.sh`) keeps the volume `configs-data` a copy of `CONFIGS_REPO` at `CONFIGS_BRANCH`, every `CONFIGS_SYNC_INTERVAL` seconds (default 900) and whenever `POST /admin/sync` asks. It is a mirror, not a working copy: each pass sets the remote's address again, fetches the branch and moves the checkout to it, so it follows a force push, and a new `CONFIGS_REPO` or `CONFIGS_BRANCH` in `.env` takes effect when the container restarts (`docker compose up -d configs-sync`), even though the old clone is still in the volume. The API and the workers see the volume read-only and read the spec from disk at every submission, so a pulled change applies to the next job.

`POST /admin/sync` does not write the checkout either: the API leaves a request in a second small volume (`configs-sync-state`), the sidecar pulls within two seconds and writes there what happened, and the API answers with it.

To publish a change:

1. Merge the change in the registry repository.
2. `POST /admin/sync` with an admin key: the sidecar pulls at once, the answer says which commit (`head`) new jobs will record, and the official cubes the server does not have yet are queued. Or wait for the next pull.

A record keeps the commit and the full spec it was created with; a later change to the file does not affect it, nor its reproductions.

## Inline specs

`POST /submit_job_inline` takes the TOML text in the request instead of a registry name. It is meant for trying out a spec. The record stores the spec and can be reproduced, but `model_commit` is `local-inline`: the spec does not exist in any versioned file. Move it to the registry before producing results to publish.

Inline specs come from anyone with an API key, so by default they may not set `package`, and `executor_module` must be one of `DISSMODEL_INLINE_MODULES` (default `dissmodel,disslucc,disscube,worker.executors`) or below one. A model that needs its own package goes to the registry. `DISSMODEL_INLINE_ALLOW_PACKAGES=1` lifts both limits.

## Commands

```bash
curl -H "X-API-Key: $KEY" http://localhost:8000/models                    # list
curl -H "X-API-Key: $KEY" http://localhost:8000/models/lucc_continuous    # one spec
curl -X POST -H "X-API-Key: $ADMIN_KEY" http://localhost:8000/admin/sync  # commit in use
```

A spec that does not parse appears in `GET /models` with an `error` field instead of disappearing from the list.
