# Held tests

`pytest` does not collect this directory; `tests/conftest.py` skips it.

It holds `test_bson_vectors.py`: the BSON vector rows split out of `tests/test_bson.py`, which the
corpus and the shared codec still use.

Put a new test of the ring client in `tests/`, where `pytest` runs it.
