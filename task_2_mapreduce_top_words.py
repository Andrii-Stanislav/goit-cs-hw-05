#!/usr/bin/env python3
"""
MapReduce word frequency visualizer
-----------------------------------
Downloads text from a URL, computes word frequencies using a simple
MapReduce pattern with multithreading, and visualizes the top-N words.

Usage:
    python mapreduce_top_words.py --url https://www.gutenberg.org/files/98/98-0.txt --top 10 --workers 8 --output chart.png
"""
from __future__ import annotations

import argparse
import collections
from collections import Counter
import concurrent.futures as futures
import html
import io
import math
import re
import sys
import urllib.request
from pathlib import Path
from typing import Iterable, List, Tuple

import matplotlib.pyplot as plt


WORD_RE = re.compile(r"[A-Za-z']+", re.UNICODE)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Analyze word frequency via MapReduce and visualize top words."
    )
    parser.add_argument("--url", required=True, help="URL of a plain text resource.")
    parser.add_argument("--top", type=int, default=10, help="How many top words to show.")
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Number of worker threads to use for the Map and Reduce phases.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to save the plot (PNG). If omitted, the plot will be shown.",
    )
    return parser.parse_args()


def fetch_text(url: str) -> str:
    with urllib.request.urlopen(url) as resp:
        charset = resp.headers.get_content_charset() or "utf-8"
        data = resp.read()
    text = data.decode(charset, errors="replace")
    return html.unescape(text)


def chunk_indices(n: int, parts: int) -> List[Tuple[int, int]]:
    """Return [ (start, end), ... ] slicing indices to split n items into parts chunks."""
    parts = max(1, parts)
    base = n // parts
    rem = n % parts
    result = []
    start = 0
    for i in range(parts):
        extra = 1 if i < rem else 0
        end = start + base + extra
        result.append((start, end))
        start = end
    return result


def tokenize(text: str) -> List[str]:
    return [m.group(0).lower() for m in WORD_RE.finditer(text)]


def map_worker(tokens: List[str]) -> Counter:
    # Simple mapper: count words in the given token slice
    return Counter(tokens)


def reduce_worker(c1: Counter, c2: Counter) -> Counter:
    c1.update(c2)
    return c1


def mapreduce_count(tokens: List[str], workers: int) -> Counter:
    # MAP phase
    indices = chunk_indices(len(tokens), workers)
    slices = [tokens[a:b] for a, b in indices if a < b]

    with futures.ThreadPoolExecutor(max_workers=workers) as ex:
        mapped = list(ex.map(map_worker, slices))

        # REDUCE phase (pairwise reduction across mapped counters)
        while len(mapped) > 1:
            # Reduce in parallel in pairs
            pairs = [(mapped[i], mapped[i + 1]) for i in range(0, len(mapped) - 1, 2)]
            reduced: List[Counter] = list(ex.map(lambda p: reduce_worker(*p), pairs))
            if len(mapped) % 2 == 1:
                reduced.append(mapped[-1])
            mapped = reduced

    return mapped[0] if mapped else Counter()


def visualize_top_words(freqs: Counter, top_n: int, output: Path | None = None) -> None:
    top = freqs.most_common(top_n)
    words = [w for w, _ in top][::-1]
    counts = [c for _, c in top][::-1]

    plt.figure(figsize=(10, 5.5))
    plt.barh(words, counts, alpha=0.6)
    plt.title(f"Top {top_n} Most Frequent Words")
    plt.xlabel("Frequency")
    plt.ylabel("Words")
    plt.tight_layout()
    if output:
        plt.savefig(output, dpi=150)
        print(f"Saved plot to: {output}")
    else:
        plt.show()


def main() -> None:
    args = parse_args()
    text = fetch_text(args.url)
    tokens = tokenize(text)
    freqs = mapreduce_count(tokens, max(1, args.workers))
    visualize_top_words(freqs, args.top, args.output)


if __name__ == "__main__":
    main()
