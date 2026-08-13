"""Suite-wide guards that keep the tests fast and self-contained."""

from unittest.mock import patch

import pytest


@pytest.fixture(autouse=True)
def no_real_sleep():
    """Keep every test from spending a pause in real time.

    The 429 path waits in whole minutes, so a test that lets one through sleeps
    for minutes and reads as a hung suite rather than as a failure. Tests that
    assert on the pauses patch ``time.sleep`` themselves, over this one.
    """
    with patch("time.sleep"):
        yield
