"""CLI utility to generate a reproducible synthetic RGB image."""
from __future__ import annotations

import argparse
from pathlib import Path

from imageio.v3 import imwrite

from metrics import make_synthetic_image


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--height", type=int, default=256)
    parser.add_argument("--width", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261130)
    parser.add_argument("--output", type=Path, default=Path("synthetic.png"))
    args = parser.parse_args()
    image = make_synthetic_image(args.height, args.width, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    imwrite(args.output, image)
    print(f"imagem {args.width}x{args.height}, seed={args.seed}: {args.output}")


if __name__ == "__main__":
    main()
