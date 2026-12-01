"""Predetermined paired comparison boundary and missing-run tests."""

from compare_paired import compare_rates

assert compare_rates([40, 40, 41], [36, 36, 40])["relative_pass"]
assert not compare_rates([40, 40, 41], [35, 35.99, 40])["relative_pass"]
# The maximum is not the median: a single fast attempt cannot rescue a regression.
assert not compare_rates([40, 41, 42], [35, 36, 60])["relative_pass"]
for main, candidate in (([40, 40], [40, 40, 40]),
                        ([40, 40, 40], [40, 40, float("nan")]),
                        ([0, 40, 40], [40, 40, 40])):
    try:
        compare_rates(main, candidate)
    except AssertionError:
        pass
    else:
        raise AssertionError("accepted incomplete or invalid paired results")
print("S1 paired rate policy: PASS")
