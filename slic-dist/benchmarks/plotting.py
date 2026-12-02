"""Generate publication-ready plots from actual benchmark summary rows."""
from __future__ import annotations

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def write_plots(rows, output_dir: Path, prefix: str):
    output_dir.mkdir(parents=True, exist_ok=True)
    successful = [row for row in rows if row["status"] == "ok"]
    if not successful:
        return []
    paths = []
    sizes = sorted({row["image_pixels"] for row in successful})
    labels_by_size = {row["image_pixels"]: row["image_label"] for row in successful}

    fig, axis = plt.subplots(figsize=(9, 5.5))
    for participants in sorted({row["participants"] for row in successful
                                if row["mode"] == "distributed"}):
        values = []
        errors = []
        for size in sizes:
            match = next((row for row in successful if row["image_pixels"] == size and
                          row["mode"] == "distributed" and
                          row["participants"] == participants), None)
            values.append(match["mean_seconds"] if match else float("nan"))
            errors.append(match["std_seconds"] if match else 0.0)
        axis.errorbar(sizes, values, yerr=errors, marker="o", capsize=3,
                      label=f"Distribuído ({participants} participantes)")
    local = [next((row for row in successful if row["image_pixels"] == size and
                   row["mode"] == "local"), None) for size in sizes]
    axis.errorbar(sizes, [row["mean_seconds"] if row else float("nan") for row in local],
                  yerr=[row["std_seconds"] if row else 0.0 for row in local],
                  marker="s", capsize=3, linestyle="--", label="Local (slic_local)")
    axis.set(title="Tempo médio: SLIC local e distribuído", xlabel="Imagem (pixels)",
             ylabel="Tempo total (s)")
    axis.set_xticks(sizes, [labels_by_size[size] for size in sizes])
    axis.grid(True, alpha=0.3)
    axis.legend()
    fig.tight_layout()
    path = output_dir / f"{prefix}_tempo.png"
    fig.savefig(path, dpi=160)
    plt.close(fig)
    paths.append(path)

    for metric, title, ylabel, filename in (
        ("speedup", "Speedup por participantes", "Speedup (T local / T distribuído)", "speedup"),
        ("efficiency_pct", "Eficiência por participantes", "Eficiência (%)", "eficiencia"),
    ):
        fig, axis = plt.subplots(figsize=(9, 5.5))
        for size in sizes:
            selected = sorted((row for row in successful if row["mode"] == "distributed" and
                               row["image_pixels"] == size and row[metric] is not None),
                              key=lambda row: row["participants"])
            if selected:
                axis.plot([row["participants"] for row in selected],
                          [row[metric] for row in selected], marker="o",
                          label=f"Imagem {labels_by_size[size]}")
        participant_ticks = sorted({row["participants"] for row in successful
                                    if row["mode"] == "distributed"})
        axis.set_xticks(participant_ticks, [str(int(value)) for value in participant_ticks])
        axis.set(title=title, xlabel="Participantes efetivos (workers, incluindo o líder)",
                 ylabel=ylabel)
        axis.grid(True, alpha=0.3)
        axis.legend()
        fig.tight_layout()
        path = output_dir / f"{prefix}_{filename}.png"
        fig.savefig(path, dpi=160)
        plt.close(fig)
        paths.append(path)

    fig, axis = plt.subplots(figsize=(9, 5.5))
    for mode in ("local", "distributed"):
        selected = [row for row in successful if row["mode"] == mode]
        if selected:
            axis.scatter([row["image_pixels"] for row in selected],
                         [row["mean_seconds"] for row in selected],
                         label=mode, alpha=0.8)
    axis.set(title="Escalabilidade por tamanho de imagem", xlabel="Imagem (pixels)",
             ylabel="Tempo médio (s)")
    axis.set_xticks(sizes, [labels_by_size[size] for size in sizes])
    axis.grid(True, alpha=0.3)
    axis.legend()
    fig.tight_layout()
    path = output_dir / f"{prefix}_tamanhos.png"
    fig.savefig(path, dpi=160)
    plt.close(fig)
    paths.append(path)
    return paths
