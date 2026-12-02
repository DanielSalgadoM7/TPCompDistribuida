from __future__ import annotations

import numpy as np
import pytest

from metrics import adjusted_rand_index, make_synthetic_image, speedup, summarize


def test_synthetic_image_is_reproducible_and_rgb():
    first = make_synthetic_image(32, 48, seed=91)
    second = make_synthetic_image(32, 48, seed=91)
    assert first.shape == (32, 48, 3)
    assert first.dtype == np.uint8
    assert np.array_equal(first, second)


def test_adjusted_rand_index_ignores_label_numbering():
    reference = np.array([[0, 0, 1], [1, 2, 2]])
    renamed = np.array([[12, 12, 7], [7, 4, 4]])
    assert adjusted_rand_index(reference, renamed) == pytest.approx(1.0)


def test_statistics_and_speedup_use_seconds():
    values = summarize([1.0, 2.0, 3.0])
    assert values["mean"] == pytest.approx(2.0)
    assert values["median"] == pytest.approx(2.0)
    assert values["min"] == 1.0
    assert values["max"] == 3.0
    assert speedup(8.0, 2.0) == 4.0
