#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Build the online-update artifacts for Node Hub.

Usage::

    python scripts/release.py --notes "这次更新了什么"
    python scripts/release.py --no-push

Writes ``release/node-hub-<version>.zip`` and ``release/version.json`` from
``plugin.json``, removes older zips from ``release/`` and (by default)
commits and pushes the result so the in-app update check sees it.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

PLUGIN_DIR = Path(__file__).resolve().parent.parent
RELEASE_DIR = PLUGIN_DIR / "release"
MANIFEST = RELEASE_DIR / "version.json"


def build_zip(version: str) -> Path:
    RELEASE_DIR.mkdir(parents=True, exist_ok=True)
    for old in RELEASE_DIR.glob("node-hub-*.zip"):
        old.unlink()
    target = RELEASE_DIR / f"node-hub-{version}.zip"
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(PLUGIN_DIR.rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(PLUGIN_DIR)
            if rel.parts[0] == "release":
                continue
            if rel.parts[0] == "scripts":
                continue
            if "__pycache__" in rel.parts or path.suffix == ".pyc":
                continue
            if path.name == "node.env.ps1":
                continue
            archive.write(path, arcname=str(Path("node-hub") / rel))
    return target


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--notes", default="", help="release notes for the UI")
    parser.add_argument("--no-push", action="store_true", help="only build")
    parser.add_argument(
        "--no-local",
        action="store_true",
        help="do not publish to the local NAS release directory",
    )
    parser.add_argument(
        "--local-dir",
        default="",
        help="local release directory (default: ~/.qwenpaw/node-hub/release)",
    )
    args = parser.parse_args()

    manifest = json.loads((PLUGIN_DIR / "plugin.json").read_text(encoding="utf-8"))
    version = str(manifest["version"])
    zip_path = build_zip(version)
    MANIFEST.write_text(
        json.dumps(
            {
                "version": version,
                "zip": zip_path.name,
                "notes": args.notes,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"built {zip_path} ({zip_path.stat().st_size // 1024} KB)")
    print(f"wrote {MANIFEST}")

    if not args.no_local:
        local_dir = Path(
            args.local_dir
            or os.environ.get("NODE_HUB_RELEASE_DIR", "")
            or (Path.home() / ".qwenpaw" / "node-hub" / "release"),
        ).expanduser()
        if local_dir.exists():
            for old in local_dir.glob("node-hub-*.zip"):
                old.unlink(missing_ok=True)
            (local_dir / "version.json").unlink(missing_ok=True)
            target_dir = local_dir / "node-hub"
            if target_dir.exists():
                shutil.rmtree(target_dir)
        local_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(zip_path, local_dir / zip_path.name)
        (local_dir / "version.json").write_text(
            MANIFEST.read_text(encoding="utf-8"),
            encoding="utf-8",
        )
        with zipfile.ZipFile(zip_path) as archive:
            archive.extractall(local_dir)
        print(f"published locally at {local_dir}")
        print(f"local install source: {local_dir / 'node-hub'}")

    if args.no_push:
        return
    repo = PLUGIN_DIR.parent.parent.parent
    subprocess.run(
        ["git", "add", "plugins/apps/node-hub"],
        cwd=repo,
        check=True,
    )
    subprocess.run(
        ["git", "commit", "-m", f"chore(node-hub): publish {version} release"],
        cwd=repo,
        check=True,
    )
    subprocess.run(["git", "push", "origin", "main"], cwd=repo, check=True)
    print("pushed; the in-app update check will pick it up immediately")


if __name__ == "__main__":
    main()