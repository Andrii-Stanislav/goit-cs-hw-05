#!/usr/bin/env python3
"""
Async file sorter
-----------------
Reads all files in a source folder (recursively) and copies them into
subfolders of an output folder based on file extensions, using asynchronous
(concurrent) operations for scalability.

Usage:
    python async_sort_files.py --source /path/to/src --output /path/to/dst --workers 16
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import shutil
from pathlib import Path
from typing import Iterable, List


def setup_logger(verbosity: int) -> None:
    level = logging.WARNING
    if verbosity == 1:
        level = logging.INFO
    elif verbosity >= 2:
        level = logging.DEBUG
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Asynchronously copy files into subfolders by extension."
    )
    parser.add_argument(
        "--source",
        "-s",
        type=Path,
        required=True,
        help="Source folder to read files from (recursively).",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        required=True,
        help="Destination folder where files will be copied.",
    )
    parser.add_argument(
        "--workers",
        "-w",
        type=int,
        default=os.cpu_count() * 5 if os.cpu_count() else 16,
        help="Max number of concurrent file copy tasks.",
    )
    parser.add_argument(
        "-v",
        action="count",
        default=0,
        help="Increase verbosity (-v for INFO, -vv for DEBUG).",
    )
    return parser.parse_args()


async def list_all_files(src: Path) -> List[Path]:
    """Return a list of all files under src recursively, offloaded to a thread."""
    def _walk(p: Path) -> List[Path]:
        files: List[Path] = []
        for root, _, filenames in os.walk(p):
            for name in filenames:
                files.append(Path(root) / name)
        return files

    files = await asyncio.to_thread(_walk, src)
    logging.info("Discovered %d files under %s", len(files), src)
    return files


def _ext_folder_for(path: Path) -> str:
    ext = path.suffix.lower().lstrip(".")
    return ext if ext else "_no_ext"


async def copy_file(src_file: Path, dst_root: Path, sem: asyncio.Semaphore) -> None:
    """Copy a single file to its extension-based subfolder with metadata preserved."""
    async with sem:
        try:
            sub = _ext_folder_for(src_file)
            dst_dir = dst_root / sub
            await asyncio.to_thread(dst_dir.mkdir, parents=True, exist_ok=True)
            dst_path = dst_dir / src_file.name
            # If a file with the same name exists, create a unique name.
            if dst_path.exists():
                stem, suffix = src_file.stem, src_file.suffix
                i = 1
                while (dst_dir / f"{stem} ({i}){suffix}").exists():
                    i += 1
                dst_path = dst_dir / f"{stem} ({i}){suffix}"

            await asyncio.to_thread(shutil.copy2, src_file, dst_path)
            logging.debug("Copied %s  ->  %s", src_file, dst_path)
        except Exception as exc:  # noqa: BLE001
            logging.error("Failed to copy %s: %s", src_file, exc)


async def read_folder_and_copy(src: Path, dst: Path, workers: int) -> None:
    """Enumerate files and dispatch concurrent copy tasks."""
    if not src.exists() or not src.is_dir():
        raise FileNotFoundError(f"Source folder does not exist or is not a directory: {src}")
    await asyncio.to_thread(dst.mkdir, parents=True, exist_ok=True)

    files = await list_all_files(src)
    sem = asyncio.Semaphore(max(1, workers))

    tasks = [asyncio.create_task(copy_file(f, dst, sem)) for f in files]
    if tasks:
        await asyncio.gather(*tasks)


async def amain(args: argparse.Namespace) -> None:
    await read_folder_and_copy(args.source.resolve(), args.output.resolve(), args.workers)


def main() -> None:
    args = parse_args()
    setup_logger(args.v)
    try:
        asyncio.run(amain(args))
    except Exception as exc:  # noqa: BLE001
        logging.exception("Fatal error: %s", exc)


if __name__ == "__main__":
    main()
