#!/usr/bin/env python3

import json
import subprocess
import tempfile
from pathlib import Path


def write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


def main() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    script = repo_root / "scripts" / "coverage-summary.sh"

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        lib_rs = tmp_path / "crates" / "demo" / "src" / "lib.rs"
        compat_rs = tmp_path / "crates" / "demo" / "src" / "compat_access.rs"
        util_rs = tmp_path / "crates" / "demo" / "src" / "util.rs"
        lcov = tmp_path / "lcov.info"

        write(
            lib_rs,
            "\n".join(
                [
                    "pub fn prod() {}",
                    "#[cfg(test)]",
                    "mod compat_access;",
                    "#[cfg(test)]",
                    "fn inline_only() {}",
                    "mod util;",
                    "pub fn prod_two() { util::touch(); }",
                    "",
                ]
            ),
        )
        write(compat_rs, "pub fn helper() {}\n")
        write(util_rs, "pub fn touch() {}\n")
        write(
            lcov,
            "\n".join(
                [
                    f"SF:{lib_rs}",
                    "DA:1,1",
                    "DA:2,1",
                    "DA:3,1",
                    "DA:4,1",
                    "DA:5,1",
                    "DA:6,1",
                    "DA:7,1",
                    "end_of_record",
                    f"SF:{compat_rs}",
                    "DA:1,1",
                    "end_of_record",
                    f"SF:{util_rs}",
                    "DA:1,1",
                    "end_of_record",
                    "",
                ]
            ),
        )

        summary = subprocess.check_output([str(script), str(lcov)], text=True)
        data = json.loads(summary)

        crate = data["crates"]["demo"]
        assert crate["lines"] == 4, crate
        assert crate["hits"] == 4, crate
        assert crate["pct"] == 100.0, crate
        assert data["total"]["lines"] == 4, data["total"]
        assert data["total"]["hits"] == 4, data["total"]


if __name__ == "__main__":
    main()
