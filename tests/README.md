# tests

Tests for the rules the pipeline applies to every message: the nine rejection reasons in their fixed
order, the status the notebook recomputes, the alert construction, and the alert cooldown.

They run on plain Python. No Spark, no Kafka, no Fabric workspace, no network, and no credentials.

## Run them

```
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install pytest
python -m pytest tests -v
```

From the repository root. Nothing else has to be installed; `pytest` is the only dependency.

The same command runs in GitHub Actions on every push and pull request
(`.github/workflows/tests.yml`).

## What is here

| File | What it covers |
|---|---|
| `test_validation.py` | One case per rejection reason, the cases where a rule must not fire, the order between rules (first failure wins), and the recomputed status |
| `test_alerts.py` | Which values raise an alert, that an unset limit never fires, that critical wins over warning, the alert row shape, and the cooldown key |
| `test_thresholds.py` | The real `generator/sensor_thresholds.csv`: its shape, its internal consistency, and that its numbers still match the simulator's own configuration |
| `test_notebook_parity.py` | That `processing/IoT_Spark_Processing.ipynb` and `processing/rules.py` still agree |
| `conftest.py`, `helpers.py` | The shared message, the paths, and the fixtures |

## Why there are two copies of the rules

The notebook has to keep running inside Fabric, from a Lakehouse with no repository next to it, so it
cannot import `processing/rules.py` at runtime. `rules.py` is the readable, testable statement of the
same rules, and `test_notebook_parity.py` is what keeps the two from drifting: it reads the notebook's
own code and fails if the rule order, the reasons, the constants, the sensor list, the alert key, the
limit columns or the condition behind each rule stop matching.

It compares structure, not results. A change inside a condition that keeps the same column names and
operators, such as `>` becoming `>=`, would not be caught, because running the notebook's Spark
expressions needs a Spark session. If that matters more than the portability, the next step is a
Spark-based test that runs `parse_and_validate` itself.

## What these tests are not

They do not test the streams, the Delta writes, the checkpoints or the dashboard. Delivery is
at-least-once and the `MERGE` is what makes a replay safe; that is described in
`docs/adr/0003-delivery-guarantees.md`, not tested here.
