"""Fixtures for the rule tests. Everything is read from the repository as it is, not from a copy."""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

# This directory first, so helpers.py imports whether pytest has already put it on the path or not.
_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from helpers import BASE_EVENT, GENERATOR, MISSING, NOTEBOOK, PROCESSING, REPO_ROOT, THRESHOLDS  # noqa: E402,F401

# rules.py lives next to the notebook, and simulator.py next to its own tests.
for _path in (PROCESSING, GENERATOR):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))


@pytest.fixture(scope="session")
def devices():
    """The real thresholds file, loaded once."""
    import rules

    return rules.load_device_rules(str(THRESHOLDS))


@pytest.fixture
def event_json():
    """Build a message as JSON text. ``MISSING`` removes a field instead of setting it to null."""

    def build(**changes):
        row = dict(BASE_EVENT)
        row.update(changes)
        return json.dumps({k: v for k, v in row.items() if v != MISSING})

    return build


@pytest.fixture
def utc():
    """Parse a timestamp the way the pipeline does, for use as the Kafka arrival time."""

    def parse(text):
        return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)

    return parse
