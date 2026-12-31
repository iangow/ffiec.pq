"""Install staged files with per-directory writer exclusion and rollback."""

import os
import shutil
from datetime import UTC, datetime
from pathlib import Path
from tempfile import mkdtemp

from filelock import FileLock

from ._provenance import sha256


def _backup(paths, root, archive):
    """Finish the entire snapshot before replacing the first destination."""
    folder = Path(mkdtemp(dir=root, prefix=".ffiec-backup-"))
    try:
        for path in paths:
            target = folder / path.name
            if not archive:
                # Temporary rollback links survive a rename of the original.
                try:
                    os.link(path, target)
                    continue
                except OSError:
                    pass
            shutil.copy2(path, target)
        if archive:
            parent = root / "archive"
            parent.mkdir(exist_ok=True)
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
            suffix = folder.name.removeprefix(".ffiec-backup-")
            folder = folder.rename(parent / f"{stamp}-{suffix}")
        return folder
    except BaseException:
        shutil.rmtree(folder)
        raise


def install(root, staged, *, archive, zip_digest=None):
    """Install a quarter, a processing log, or a ZIP and its DCF together."""
    with FileLock(root / ".ffiec-pq.lock"):
        targets = {root / path.name: path for path in staged}
        existing = []
        for path in targets:
            if path.is_symlink() or (path.exists() and not path.is_file()):
                raise OSError(f"Expected a regular file at {path}")
            if path.exists():
                existing.append(path)
        if zip_digest is not None:
            # A forced fetch of identical ZIP bytes only renews the receipt.
            dest = staged[0]
            current = root / dest.name
            if current in existing and sha256(current) == zip_digest:
                del targets[current]
                existing.remove(current)
                archive = False
        backup = _backup(existing, root, archive) if existing else None
        installed = []
        try:
            for path, source in targets.items():
                source.replace(path)
                installed.append(path)
        except BaseException:
            # Leave any remaining backups in place if rollback itself fails.
            for path in reversed(installed):
                if path in existing:
                    (backup / path.name).replace(path)
                else:
                    path.unlink()
            if backup:
                shutil.rmtree(backup)
            raise
        if backup and not archive:
            shutil.rmtree(backup)
