from __future__ import annotations

import numpy as np

import slic_core


def test_local_slic_returns_complete_valid_label_map():
    rng = np.random.default_rng(7)
    image = rng.random((24, 32, 3), dtype=np.float32) * 100
    labels = slic_core.slic_local(image, k=16, m=10, max_iter=3)
    assert labels.shape == (24, 32)
    assert labels.dtype == np.int32
    assert (labels >= 0).all()
    assert labels.max() >= 0
