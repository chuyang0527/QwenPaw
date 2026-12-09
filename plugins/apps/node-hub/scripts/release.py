#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Build and publish the Node Hub release artifacts.

One command for a release::

    python scripts/release.py \
      --version 0.9.50 \
      --notes "这次更新了什么" \
      --gitee-dir E:\\work\\qwenpaw-node-hub-gitee

It will:

1. bump ``plugin.json`` when ``--version`` is given;
2. build ``release/node-hub-<version>.zip`` + ``release/version.json``;
3. publish to the local NAS directory (``--local-dir`` or
   ``~/.qwenpaw/node-hub/release``);
4. mirror the zip + manifest into the Gitee release repository and push;
5. commit and push the source change in the QwenPaw repository.

``--no-push`` builds and copies files without any git push.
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


def run(command: list[str], cwd: Path, *, check: bool = True) -> int:
    result = subprocess.run(command, cwd=cwd, check=False)
    if check and result.returncode != 0:
        raise SystemExit(f"command failed: {' '.join(command)}")
    return result.returncode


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
            if rel.parts[0] in {"release", "scripts"}:
                continue
            if "__pycache__" in rel.parts or path.suffix == ".pyc":
                continue
            if path.name == "node.env.ps1":
                continue
            archive.write(path, arcname=str(Path("node-hub") / rel))
    return target


def sync_gitee(
    gitee_dir: Path,
    zip_path: Path,
    version: str,
    push: bool,
) -> None:
    gitee_dir.mkdir(parents=True, exist_ok=True)
    for old in gitee_dir.glob("node-hub-*.zip"):
        old.unlink()
    shutil.copy2(zip_path, gitee_dir / zip_path.name)
    shutil.copy2(MANIFEST, gitee_dir / "version.json")
    print(f"synced Gitee release dir: {gitee_dir}")
    if not push:
        return
    run(["git", "add", "-A"], gitee_dir)
    commit = subprocess.run(
        ["git", "commit", "-m", f"release: node-hub {version}"],
        cwd=gitee_dir,
        check=False,
    )
    if commit.returncode != 0:
        print("Gitee: nothing to commit")
    if run(["git", "push", "origin", "main"], gitee_dir, check=False) != 0:
        print("Gitee push failed (check credentials), files are synced locally")
    else:
        print("Gitee pushed")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--notes", default="", help="release notes for the UI")
    parser.add_argument("--version", default="", help="new version to write first")
    parser.add_argument("--no-push", action="store_true", help="build only")
    parser.add_argument(
        "--no-local",
        action="store_true",
        help="do not publish to the local release directory",
    )
    parser.add_argument(
        "--local-dir",
        action="append",
        default=[],
        help=(
            "local release directory; repeat to publish to several "
            "(default: ~/.qwenpaw/node-hub/release)"
        ),
    )
    parser.add_argument(
        "--gitee-dir",
        default=os.environ.get("NODE_HUB_GITEE_DIR", ""),
        help="local checkout of the Gitee release repository",
    )
    args = parser.parse_args()

    manifest_path = PLUGIN_DIR / "plugin.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if args.version:
        manifest["version"] = args.version.strip()
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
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

    if not args.no_local:
        raw_dirs = list(args.local_dir)
        if not raw_dirs:
            env_dir = os.environ.get("NODE_HUB_RELEASE_DIR", "")
            raw_dirs = [
                env_dir
                or str(Path.home() / ".qwenpaw" / "node-hub" / "release"),
            ]
        for raw_dir in raw_dirs:
            local_dir = Path(raw_dir).expanduser()
            if local_dir.exists():
                for old in local_dir.glob("node-hub-*.zip"):
                    old.unlink(missing_ok=True)
                (local_dir / "version.json").unlink(missing_ok=True)
                target_dir = local_dir / "node-hub"
                if target_dir.exists():
                    shutil.rmtree(target_dir)
            local_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(zip_path, local_dir / zip_path.name)
            shutil.copy2(MANIFEST, local_dir / "version.json")
            with zipfile.ZipFile(zip_path) as archive:
                archive.extractall(local_dir)
            print(f"published locally at {local_dir}")
            print(f"local install source: {local_dir / 'node-hub'}")

    if args.gitee_dir:
        sync_gitee(
            Path(args.gitee_dir).expanduser(),
            zip_path,
            version,
            push=not args.no_push,
        )

    if args.no_push:
        return

    repo = PLUGIN_DIR.parent.parent.parent
    run(["git", "add", "plugins/apps/node-hub"], repo)
    commit = subprocess.run(
        ["git", "commit", "-m", f"chore(node-hub): publish {version} release"],
        cwd=repo,
        check=False,
    )
    if commit.returncode != 0:
        print("QwenPaw repo: nothing to commit")
    if run(["git", "push", "origin", "main"], repo, check=False) != 0:
        print("GitHub push failed; the local commit is kept")
    else:
        print("GitHub pushed")


if __name__ == "__main__":
    main()