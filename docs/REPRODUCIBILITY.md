# Reproducibility

The [experimental report](../evaluation/REPORT.md) is authoritative for the final deployed-pipeline evaluation. Its [metrics](../evaluation/metrics.json) and [sanitized capture](../evaluation/dataset.json.gz) are distinct from earlier seeded simulations and live-collected offline replays. The [public replay format](../evaluation/replay/README.md) describes a 600-event chronological subset, while benchmark data use the full Phase 8 window.

## Recreate the final evaluation

Use Python 3.12, the project requirements, `fastjsonschema`, and Matplotlib 3.10.8.

```sh
python evaluation/analyze.py
python evaluation/figures.py
python -m unittest discover -s evaluation -v
```

The analysis rebuilds metrics and replay from the committed capture. The figure script exports PNG and SVG from measured data. For a fresh read-only Kafka capture, follow the commands and capture method in [the report](../evaluation/REPORT.md#reproduction). Keep private raw captures outside the repository. The final analysis reports fixed thresholds, the comparable detector cohort and independent versus common availability. Neither reproducing the reported metrics nor replaying the session updates any model.

## Offline development checks

```sh
python -m pip install -r requirements.txt -r dashboard/backend/requirements.txt
python -m unittest discover -s tests -v
python -m unittest discover -s dashboard/backend -v
npm ci --prefix dashboard/frontend
npm test --prefix dashboard/frontend
npm run typecheck --prefix dashboard/frontend
```

The services and dashboard tests use test data or Kafka stubs. Earlier physics and fusion experiments can be rerun with their original seeded inputs:

```sh
PYTHONPATH=. python tests/evaluate_physics.py --example
PYTHONPATH=. python tests/evaluate_physics_recovery.py
PYTHONPATH=. python tests/evaluate_fusion.py
```

The recovery evaluator can also use `--capture DIRECTORY` with a saved enriched and ground-truth JSONL pair. The fusion evaluator accepts enriched, ground truth, physics and ML JSONL files named by Kafka topic, with `payload` and `broker_time_ms` per record.

To train the ML models in a separate experiment, run `python -m services.ml.train` from a disposable checkout so the deployed artifact remains intact. The train command also accepts `--capture DIRECTORY` with enriched and truth topic JSONL, and optionally physics results, for offline evaluation. Each record wraps the event as `payload`. The training, calibration and synthetic holdout splits use independent seeds, vehicle IDs and histories. See [model architecture](ARCHITECTURE.md#ml-anomaly-detection).
