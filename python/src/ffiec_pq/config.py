"""Project and session defaults for Call Report repositories."""

import os
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from dotenv import dotenv_values, find_dotenv, set_key

_SESSION: dict[str, str] = {}
_ROOTS = {"DATA_DIR": "Parquet files", "RAW_DATA_DIR": "ZIP files"}


def _project():
    disabled = os.getenv("PYTHON_DOTENV_DISABLED", "").strip().lower()
    if disabled not in {"1", "true", "yes", "on", "t", "y"}:
        path = find_dotenv(usecwd=True)
        if path and Path(path).is_file():
            return dotenv_values(path)
    return {}


def _setting(key):
    if key in _SESSION:
        return _SESSION[key], "session"
    value = _project().get(key)
    if value:
        return value, ".env"
    value = os.getenv(key)
    return (value, "environment") if value else (None, "unset")


def _directory(value, key):
    if not isinstance(value, (str, Path)):
        raise TypeError(f"{key} must be a string or Path")
    if not str(value).strip() or any(c in str(value) for c in "\r\n\0"):
        raise ValueError(f"{key} must be a nonempty single-line path")
    return Path(value).expanduser().resolve()


def _root(path, key):
    if path is None:
        path, _ = _setting(key)
    if path is None:
        raise ValueError(f"Provide {key.lower()} or set {key}.")
    return _directory(path, key)


def doctor() -> dict:
    """Inspect directory settings and download support offline.

    Returns
    -------
    dict
        JSON-compatible package version, optional collector availability,
        effective directory paths, sources and existence checks. Unset
        paths are None. No folders are created and no data are read.
        Use update_ffiec(dry_run=True) to check for new data online.
    """
    result = {
        "version": version("ffiec-pq"),
        "download_available": find_spec("ffiec_data_collector") is not None,
    }
    for key in _ROOTS:
        name = key.lower()
        value, source = _setting(key)
        root = _directory(value, key) if value else None
        result[name] = str(root) if root else None
        result[name + "_source"] = source
        result[name + "_configured"] = root is not None
        result[name + "_exists"] = root is not None and root.is_dir()
        result[name + "_ffiec_exists"] = (
            root is not None and (root / "ffiec").is_dir()
        )
    return result


def _save(path, values):
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError("Only a regular .env file can be updated")
    with TemporaryDirectory(dir=path.parent) as tmp:
        stage = Path(tmp) / ".env"
        if path.exists():
            stage.write_bytes(path.read_bytes())
        for key, value in values.items():
            set_key(stage, key, value)
        saved = dotenv_values(stage)
        if any(saved.get(k) != v for k, v in values.items()):
            raise ValueError("Cannot save these directory names literally")
        stage.chmod(0o600)
        stage.replace(path)


def configure(
    *,
    data_dir: str | Path | None = None,
    raw_data_dir: str | Path | None = None,
    save: bool | None = None,
) -> Path | None:
    """Set directory defaults for this session or a project.

    With no paths, prompt for missing settings only. Explicit function
    arguments override session settings, the nearest project .env file,
    then environment variables. The process environment is unchanged.

    Parameters
    ----------
    data_dir : str or Path, optional
        Parent of the ffiec directory for Parquet files.
    raw_data_dir : str or Path, optional
        Parent of the ffiec directory for ZIP files.
    save : bool, optional
        Offer to save the settings in the current directory's .env.
        Defaults to true for interactive setup and false for supplied
        paths. Only an explicit yes writes a file. Keep it out of Git.

    Returns
    -------
    pathlib.Path or None
        File saved, or None for session-only settings or no changes.
    """
    if save is not None and not isinstance(save, bool):
        raise TypeError("save must be a boolean")
    supplied = {"DATA_DIR": data_dir, "RAW_DATA_DIR": raw_data_dir}
    values = {
        k: _directory(v, k).as_posix()
        for k, v in supplied.items()
        if v is not None
    }
    if not values:
        for key, label in _ROOTS.items():
            if _setting(key)[0]:
                continue
            default = Path.cwd() / ("pq" if key == "DATA_DIR" else "raw")
            try:
                reply = input(f"{key} ({label}) [{default}]: ").strip()
            except (EOFError, OSError) as exc:
                raise ValueError(
                    "Pass data_dir and raw_data_dir directly to configure()"
                ) from exc
            values[key] = _directory(reply or default, key).as_posix()
        if not values:
            return None
        if save is None:
            save = True

    target = None
    if save:
        path = Path.cwd() / ".env"
        try:
            answer = input(f"Save {', '.join(values)} to {path}? [y/N] ")
        except (EOFError, OSError):
            answer = ""
        if answer.strip().lower() in {"y", "yes"}:
            # A new project file can shadow its parent's .env. Keep any
            # inherited root for this session without copying it to disk.
            inherited = {k: _setting(k)[0] for k in _ROOTS if k not in values}
            _save(path, values)
            for k, value in inherited.items():
                if value and _setting(k)[0] != value:
                    _SESSION[k] = value
            target = path
    _SESSION.update(values)
    return target


def reset_config() -> None:
    """Clear session overrides, leaving saved settings and files in place."""
    _SESSION.clear()
