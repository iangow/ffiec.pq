"""Prepare the site build's private data and CLI reference."""

import os
from pathlib import Path

import ffiec_pq as fp
from ffiec_pq._cli import _parser


def main():
    if os.environ.get("FFIEC_SITE_BUILD") != "1":
        raise SystemExit("Run Rscript scripts/build-site.R")
    assert fp.update_ffiec(offline=True, periods=["2026-09-30"]).is_empty()
    work = fp.update_ffiec(offline=True, schedules=["RC", "POR"])
    assert work.height == 5 and work["rebuild"].all()

    # Keep every command and option in sync with the installed CLI.
    parser = _parser()
    lines = []
    commands = next(a.choices for a in parser._actions if a.dest == "command")
    for name, command in commands.items():
        lines.extend(
            [
                f"## {name} {{#{name}}}",
                "",
                "```text",
                command.format_help().strip(),
                "```",
                "",
            ]
        )
    Path("site/_commands.qmd").write_text("\n".join(lines), encoding="utf-8")


if __name__ == "__main__":
    main()
