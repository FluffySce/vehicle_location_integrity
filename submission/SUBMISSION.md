# R3GE Integrity · Hackathon submission

## Project description

R3GE Integrity helps a fleet operator decide when a vehicle’s reported GPS position can be trusted. It compares GPS with how the vehicle appears to move, using a physics model and machine learning to catch different kinds of disagreement. The system can return a supported alternative position or withhold the position when the evidence is too weak.

On 1,800 matched events from our deployed Condense pipeline, fusion achieved the highest anomaly-detection F1 of the tested methods at 75.0% on the comparable subset. The public dashboard lets judges inspect what the system reported and why. The experiment processed live-streamed synthetic telemetry and controlled GPS faults.

## How we used Condense

Condense runs the computational pipeline. The native Telematics Simulator starts the stream, and Condense-managed Kafka carries observations between the enrichment, physics, ML and fusion applications. We built, published and deployed each custom application independently in Condense. Fusion results feed the dashboard output connector. We used the Pipeline Canvas to see how services were wired by topic, monitor their deployments and inspect logs. A separate simulation truth topic supported evaluation. The public Vercel site replays a sanitized recording of that pipeline.

## Project links

| Field | Link or value |
| --- | --- |
| GitHub repository | https://github.com/FluffySce/vehicle_location_integrity |
| Public interactive dashboard | https://r3ge-integrity.vercel.app/ |
| Experimental report | [evaluation/REPORT.md](../evaluation/REPORT.md) · https://github.com/FluffySce/vehicle_location_integrity/blob/main/evaluation/REPORT.md |
| Demo video | [Add unlisted video URL, up to five minutes] |
| Submission ZIP | [Add publicly shared download URL for `{team_name}.zip`] |

## Team information

Fill in the organizer’s form privately. Add one row per person.

**Team name:** [Official team name]

| Member name | Email | Phone |
| --- | --- | --- |
| [Full name] | [Email address] | [Phone number] |

## Jury access

[Add the approved workspace invitation or access instructions and identify the Condense pipeline the jury should open. Provide access through the workspace’s authorized process. Keep passwords out of the form.]

## Commit SHA

[Paste the full 40-character SHA of the final judged commit here in the submission form.]

After adding the confirmed license and any final edits, run `git rev-parse HEAD` from the repository root. Push that commit and verify the SHA resolves on GitHub.

## Submission archive

Place the genuine screenshot of the running Condense Pipeline Canvas at `docs/assets/screenshots/condense-pipeline.png`. Check that it shows the relevant topology and that private settings, secrets and unrelated workspace details are out of frame. The README reserves this location. After supplying the screenshot, replace its visible placeholder there with the image.

With the screenshot in place, run this command from the repository root. Supply the official team name when prompted. It archives only the three listed images.

```sh
(
  printf 'Official team name: '
  IFS= read -r team_name
  case "$team_name" in ''|*/*|*\\*) printf '%s\n' 'Use a non-empty name without path separators.' >&2; exit 1;; esac
  archive="./${team_name}.zip"
  test -f docs/assets/screenshots/condense-pipeline.png || { printf '%s\n' 'Add the actual Condense screenshot first.' >&2; exit 1; }
  test ! -e "$archive" || { printf '%s\n' 'An archive with that name already exists.' >&2; exit 1; }
  zip -j "$archive" \
    docs/assets/architecture/r3ge-architecture.png \
    docs/assets/architecture/r3ge-architecture.svg \
    docs/assets/screenshots/condense-pipeline.png &&
  unzip -l "$archive"
)
```

Upload the ZIP to the chosen storage provider and give it **Anyone with the link** access. Check the public download in a private browser window.

## Before submitting

- [ ] Confirm the team name and enter every member’s name, email and phone privately.
- [ ] Record and upload a demo video of at most five minutes. Check access in a private window.
- [ ] Capture the actual Condense pipeline screenshot and replace the README placeholder.
- [ ] Build and upload the ZIP. Verify all three filenames and public download access.
- [ ] Confirm the open-source license with the team, add it, and review the [publication audit](PUBLICATION_REVIEW.md) before making the repository public.
- [ ] Check the GitHub repository, final full commit SHA, experiment report, public dashboard, demo video and archive links without your signed-in session.
- [ ] Verify the jury’s Condense access instructions with the workspace administrator. Keep passwords and tokens out of the form.
- [ ] Recheck the links if a new submission is needed before the deadline. The organizers use the latest submission.
