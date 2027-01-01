import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "scripts"))
from analyze import percentile, estimate_cost


def test_percentiles_nearest_rank():
    v = list(range(1, 101))
    assert percentile(v, 50) == 50 and percentile(v, 95) == 95 and percentile(v, 99) == 99
    assert percentile([], 50) is None and percentile([7], 95) == 7


def test_fifo_costs_more_than_standard_for_same_traffic():
    kw = dict(sent=500, received=500, deleted=500, empty_receives=300, batch=10, invocations=100,
              duration_ms_sum=5000, memory_mb=256, ddb_writes=500, api_calls=500)
    std, fifo = estimate_cost("standard", **kw), estimate_cost("fifo", **kw)
    assert fifo["sqsUsd"] > std["sqsUsd"] and std["totalUsd"] < 0.01
