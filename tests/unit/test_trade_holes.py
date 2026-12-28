from scripts.trade_holes import holes


def test_consecutive_ids_have_no_holes():
    assert holes({3: "c", 1: "a", 2: "b"}) == []


def test_every_hole_is_counted_with_its_edges():
    assert holes({1: "a", 5: "b", 6: "c", 8: "d"}) == [(3, "a", "b"), (1, "c", "d")]
