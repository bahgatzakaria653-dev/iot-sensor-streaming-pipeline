"""The notebook and rules.py must not drift apart.

Every assertion here reads ``processing/IoT_Spark_Processing.ipynb``, the code that runs in Fabric,
and compares it with ``processing/rules.py``, the code the tests exercise. Nothing is executed: the
notebook's rules are Spark expressions and need a Spark session, so this compares structure.

What it catches: a reordered rule, a renamed reason, a changed constant, a sensor added on one side,
a different alert key, a swapped condition, a rule whose limit columns changed.

What it does not catch: a change inside a condition's logic that keeps the same column names and
operators, for example turning ``>`` into ``>=``. That would need Spark, and the notebook is the only
place it runs.
"""
import ast
import json
import re

import pytest

import rules
from helpers import NOTEBOOK


def notebook_cells(kind):
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    return ["".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == kind]


@pytest.fixture(scope="module")
def code_cells():
    return notebook_cells("code")


@pytest.fixture(scope="module")
def parsed(code_cells):
    out = []
    for source in code_cells:
        try:
            out.append((source, ast.parse(source)))
        except SyntaxError:  # a cell that is not plain Python cannot be compared
            continue
    return out


def assignment(parsed, name):
    """The value node of ``name = ...`` inside the notebook's code cells."""
    found = []
    for source, tree in parsed:
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == name for target in node.targets
            ):
                found.append((source, node.value))
    assert found, f"the notebook no longer assigns {name} = ..."
    assert len(found) == 1, f"the notebook assigns {name} more than once"
    return found[0]


def literal(parsed, name):
    source, node = assignment(parsed, name)
    return ast.literal_eval(node)


def when_chain(parsed, name):
    """The ``.when(condition, "reason")`` calls of one assignment, in source order."""
    source, node = assignment(parsed, name)
    calls = []
    current = node
    while isinstance(current, ast.Call) and isinstance(current.func, ast.Attribute) and current.func.attr == "when":
        calls.append(current)
        current = current.func.value
    calls.reverse()
    out = []
    for call in calls:
        reason = call.args[1]
        assert isinstance(reason, ast.Constant) and isinstance(reason.value, str)
        out.append((reason.value, ast.get_source_segment(source, call.args[0]) or ""))
    return out


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
def test_sensor_list_matches(parsed):
    assert literal(parsed, "SENSORS") == rules.SENSORS


def test_status_words_match(parsed):
    assert literal(parsed, "STATUSES") == rules.STATUSES


def test_late_seconds_match(parsed):
    assert literal(parsed, "LATE_SECONDS") == rules.LATE_SECONDS


def test_alert_key_matches(parsed):
    assert literal(parsed, "ALERT_KEYS") == rules.ALERT_KEYS


def test_watermark_is_built_from_late_seconds(parsed):
    """The aggregate waits exactly as long as validation rejects, or the two numbers drift."""
    source, node = assignment(parsed, "WATERMARK")
    segment = ast.get_source_segment(source, node)
    assert "LATE_SECONDS" in segment


# ---------------------------------------------------------------------------
# The nine rules: order, and what each one is built from
# ---------------------------------------------------------------------------
def test_reason_order_matches(parsed):
    reasons = [reason for reason, _ in when_chain(parsed, "reason")]
    assert reasons == rules.REASON_ORDER


def test_each_reason_appears_once(parsed):
    reasons = [reason for reason, _ in when_chain(parsed, "reason")]
    assert len(reasons) == len(set(reasons)) == len(rules.REASON_ORDER)


CONDITION_MARKERS = {
    "parse_error": ["_corrupt_record"],
    "missing_field": ["event_id", "device_id", "timestamp"],
    "bad_timestamp": ["event_time"],
    "unknown_device": ["cfg_present"],
    "null_sensor": ["null_sensor"],
    "bad_type": ["bad_type"],
    "out_of_range": ["out_of_range"],
    "bad_status": ["STATUSES"],
    "late_event": ["LATE_SECONDS"],
}


@pytest.mark.parametrize("reason", rules.REASON_ORDER)
def test_each_rule_is_built_from_the_expected_pieces(reason, parsed):
    conditions = dict(when_chain(parsed, "reason"))
    assert reason in conditions, f"{reason} is no longer a rule in the notebook"
    condition = conditions[reason]
    assert condition.strip(), f"{reason} has an empty condition"
    for marker in CONDITION_MARKERS[reason]:
        assert marker in condition, f"{reason} no longer looks at {marker}: {condition}"


def test_limit_column_suffixes_are_used(parsed):
    """Every limit the rules read is the column suffix rules.LIMIT_SUFFIXES names."""
    source = "\n".join(source for source, _ in parsed)
    for suffix in rules.LIMIT_SUFFIXES.values():
        assert f"_{suffix}" in source, f"the notebook no longer uses the _{suffix} limit column"


def test_status_is_recomputed_fault_first(parsed):
    source, node = assignment(parsed, "status_calc")
    constants = [n for n in ast.walk(node) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    constants.sort(key=lambda n: (n.lineno, n.col_offset))
    strings = [n.value for n in constants]
    assert strings == ["FAULT", "WARNING", "RUNNING"], f"status_calc must check FAULT before WARNING, got {strings}"
    assert "otherwise(\"RUNNING\")" in ast.get_source_segment(source, node)


# ---------------------------------------------------------------------------
# Alerts and the cooldown
# ---------------------------------------------------------------------------
def test_severity_labels_match(parsed):
    make_alerts = next(
        ast.get_source_segment(src, n) for src, tree in parsed for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef) and n.name == "make_alerts"
    )
    assert f'"{rules.SEVERITY_CRITICAL}"' in make_alerts
    assert f'"{rules.SEVERITY_WARNING}"' in make_alerts


def test_cooldown_partitions_on_the_alert_key(parsed):
    make_alerts = next(
        ast.get_source_segment(src, n) for src, tree in parsed for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef) and n.name == "make_alerts"
    )
    match = re.search(r"partitionBy\(([^)]*)\)", make_alerts)
    assert match, "the cooldown window no longer partitions"
    keys = re.findall(r'"([^"]+)"', match.group(1))
    assert keys == rules.ALERT_KEYS, f"the cooldown key changed: {keys}"


def test_cooldown_orders_by_event_time_then_id(parsed):
    make_alerts = next(
        ast.get_source_segment(src, n) for src, tree in parsed for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef) and n.name == "make_alerts"
    )
    match = re.search(r"orderBy\(([^)]*)\)", make_alerts)
    assert match, "the cooldown window no longer orders"
    assert re.findall(r'"([^"]+)"', match.group(1)) == ["event_time", "event_id"]


# ---------------------------------------------------------------------------
# The documentation inside the notebook
# ---------------------------------------------------------------------------
def test_the_notebooks_rule_table_lists_the_reasons_in_order():
    """The table in section 4 is what a reader trusts; it must agree with the code."""
    tables = [cell for cell in notebook_cells("markdown") if "| reason | meaning |" in cell]
    assert len(tables) == 1, "the rule table in section 4 is missing or duplicated"
    rows = [line for line in tables[0].splitlines() if line.startswith("| `")]
    listed = [re.match(r"\| `([a-z_]+)`", line).group(1) for line in rows]
    assert listed == rules.REASON_ORDER
