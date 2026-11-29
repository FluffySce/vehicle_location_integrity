# Repository publication review

## Security audit

The review covered the tracked candidate worktree, local branches, their available remote-tracking refs, Git history including deleted paths, and local reflogs. Gitleaks 8.28.0 ran with full redaction over Git history and a separate export of publishable files. Both scans returned zero findings. A targeted check also examined unique Git blobs, available unreachable blobs, commit messages, environment templates, removed simulator files, deployment packaging, private-key and token patterns, and credential-bearing URLs. Compressed evaluation data and the compressed model payload were screened without deserializing the model. A comparison with the active local Kafka settings reported zero matches without printing any values.

The only environment files found in tracked history were the root `.env.example` and the removed simulator’s `.env.example`. Both use placeholders. The real root `.env` is Git-ignored. The screenshots were captured in a fresh browser context from the unauthenticated public replay and inspected visually for credentials and private workspace details. The sanitized replay and evaluation data retain synthetic positions, pseudonymous vehicle IDs, event timestamps and topic/partition/offset references used to preserve joins.

The review found no evidence of leaked credentials in the inspected material. It cannot cover deleted remote-only objects, unpublished workspaces, or credentials that scanners cannot recognize. Repeat the check when adding the Condense screenshot and before changing repository visibility. Review the screenshot for visible credentials, private configuration and unrelated workspace details.

## Open-source license

The repository has no project license file. **MIT is a recommendation pending team confirmation.** Obtain the team’s approval and confirm the copyright holder before adding a license or publishing the repository for the submission. The dependency licenses apply to their own packages.

## Third-party visual attribution

- The dashboard uses OpenFreeMap with OpenMapTiles and OpenStreetMap data. Keep the map attribution visible in screenshots and demos that show the basemap. The fleet and diagnostics captures retain the on-map credits. [OpenFreeMap attribution](https://openfreemap.org/) · [OpenStreetMap copyright and license](https://www.openstreetmap.org/copyright)
- The architecture source names DejaVu fonts and includes only text and vector geometry. The PNG rasterizes the diagram and the repository does not distribute the font files.
- The experimental figures are generated from this project’s evaluated synthetic telemetry. Their inputs and generation steps are documented in the [experimental report](../evaluation/REPORT.md#reproduction).
