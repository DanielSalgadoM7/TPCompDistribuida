"""Deterministic inputs and label-map comparison metrics for SLIC benchmarks."""
from __future__ import annotations

import math

import numpy as np


def make_synthetic_image(height: int, width: int, seed: int = 20261130) -> np.ndarray:
    if height <= 0 or width <= 0:
        raise ValueError("dimensões devem ser positivas")
    rng = np.random.default_rng(seed)
    y = np.linspace(0, 255, height, dtype=np.float32)[:, None]
    x = np.linspace(0, 255, width, dtype=np.float32)[None, :]
    noise = rng.integers(0, 32, size=(height, width), dtype=np.uint8).astype(np.float32)
    image = np.empty((height, width, 3), dtype=np.uint8)
    image[..., 0] = np.clip((x + noise) % 256, 0, 255).astype(np.uint8)
    image[..., 1] = np.clip((y + noise * 2) % 256, 0, 255).astype(np.uint8)
    image[..., 2] = rng.integers(0, 256, size=(height, width), dtype=np.uint8)
    return image


def adjusted_rand_index(labels_a, labels_b) -> float:
    """Compute ARI without introducing a scikit-learn runtime dependency."""
    a = np.asarray(labels_a).ravel()
    b = np.asarray(labels_b).ravel()
    if a.shape != b.shape or a.size == 0:
        raise ValueError("mapas de rótulos devem ter o mesmo tamanho não vazio")
    _, inverse_a = np.unique(a, return_inverse=True)
    _, inverse_b = np.unique(b, return_inverse=True)
    count_b = int(inverse_b.max()) + 1
    count_a = int(inverse_a.max()) + 1
    contingency = np.bincount(inverse_a * count_b + inverse_b,
                              minlength=count_a * count_b).reshape(
        count_a, count_b)

    def choose_two(values):
        values = np.asarray(values, dtype=np.float64)
        return values * (values - 1.0) / 2.0

    index = choose_two(contingency).sum()
    sum_rows = choose_two(contingency.sum(axis=1)).sum()
    sum_columns = choose_two(contingency.sum(axis=0)).sum()
    total = choose_two([a.size])[0]
    if total == 0:
        return 1.0 if np.array_equal(a, b) else 0.0
    expected = sum_rows * sum_columns / total
    maximum = (sum_rows + sum_columns) / 2.0
    denominator = maximum - expected
    if math.isclose(denominator, 0.0, abs_tol=1e-15):
        return 1.0
    return float((index - expected) / denominator)


def summarize(samples):
    values = np.asarray(samples, dtype=np.float64)
    if values.ndim != 1 or values.size == 0 or not np.isfinite(values).all():
        raise ValueError("amostras devem conter tempos finitos")
    return {
        "mean": float(values.mean()),
        "median": float(np.median(values)),
        "std": float(values.std(ddof=1)) if values.size > 1 else 0.0,
        "min": float(values.min()),
        "max": float(values.max()),
    }


def speedup(local_seconds: float, distributed_seconds: float) -> float:
    if local_seconds <= 0 or distributed_seconds <= 0:
        raise ValueError("tempos devem ser positivos")
    return local_seconds / distributed_seconds
