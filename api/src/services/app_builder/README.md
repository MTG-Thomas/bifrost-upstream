# App Builder

How Bifrost stores, builds and serves Apps. This folder holds only this
overview; the code lives in the files listed at the end.

An App is one row in `applications` (`models/orm/applications.py`). It holds
metadata, access control and a pointer to the code. Pages and components are
source files, not database rows. `organization_id` is NULL for a global App.

## App models

| `app_model` | Source | Build | Goes live with |
|---|---|---|---|
| `inline_v1` (legacy) | `_repo/{repo_path}/` | esbuild bundle, rebuilt on each file write | `POST /api/applications/{app_id}/publish` |
| `standalone_v2` (default) | The developer's project or a Solution | Vite build, stored per deployment | `bifrost app deploy`, or a Solution deploy |

Solution-managed Apps are read-only outside a Solution deploy.

## Inline v1 flow

1. Source files are read and written through
   `/api/applications/{app_id}/files`, the CLI or git sync.
2. A write rebuilds the bundle into `_apps/{app_id}/preview/`. A failed build
   leaves the last good bundle in place.
3. Publish rebuilds the preview and copies it to `_apps/{app_id}/live/`.
4. The client loads `/bundle-manifest`, then `/bundle-asset/{filename}`, with
   `mode=draft` or `mode=live`.

## Restoring an earlier version

Bifrost does not keep earlier published versions, and no endpoint switches back
to one. Restore the source, then release it again:

- **Inline v1:** put the older files back from git history or another copy, then
  publish. Publishing replaces the previous live bundle.
- **Independent v2:** check out the older source and run `bifrost app deploy`.
  A deploy removes the build it replaces.
- **Solution-managed:** deploy the earlier version of the Solution.

## Key files

| File | Responsibility |
|---|---|
| `routers/applications.py` | App metadata, publish, deploy, validate, export |
| `routers/app_code_files.py` | Source files, bundle and `dist` serving, dependencies |
| `repositories/applications.py` | Scoped access and publish |
| `services/app_bundler/` | Inline v1 bundles |
| `services/app_storage.py` | `_apps/` preview and live storage |
| `services/application_build.py` | Standalone v2 builds |

See `docs/architecture/server-provided-app-runtime.md` for how v2 Apps load the
web SDK.
