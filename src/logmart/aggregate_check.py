def assert_close(actual: float, expected: float, tolerance: float = 1e-6) -> None:
    assert abs(actual - expected) <= tolerance, f"{actual} != {expected}"
