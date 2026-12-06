"""Validate the package version and print its release notes."""

from argparse import ArgumentParser
from datetime import date
from pathlib import Path
import re
import tomllib


def notes(tag):
    package = tomllib.loads(Path("Cargo.toml").read_text())["package"]
    version = package["version"]
    if not re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}", version):
        raise ValueError(f"expected a stable X.Y.Z package version, got {version}")
    if tag is not None and tag != f"v{version}":
        raise ValueError(f"expected release tag v{version}, got {tag}")
    if not (package.get("license") or package.get("license-file")):
        raise ValueError("a crates.io package must declare its license")

    for path in (Path("Cargo.lock"), Path("tools/bench/Cargo.lock")):
        lock = tomllib.loads(path.read_text())
        versions = [item["version"] for item in lock["package"] if item["name"] == package["name"]]
        if versions != [version]:
            raise ValueError(f"{path} must record {package['name']} {version}")

    changelog = Path("CHANGELOG.md").read_text()
    heading_pattern = rf"^## \[{re.escape(version)}\] - (\d{{4}}-\d{{2}}-\d{{2}})$"
    matching = list(re.finditer(heading_pattern, changelog, re.MULTILINE))
    if len(matching) != 1:
        raise ValueError(f"expected one dated changelog entry for {version}")
    heading = matching[0]
    date.fromisoformat(heading[1])
    body = re.split(r"^## ", changelog[heading.end():], maxsplit=1, flags=re.MULTILINE)[0].strip()
    if not body:
        raise ValueError(f"release notes for {version} are empty")
    return body


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="Require this exact stable release tag")
    try:
        print(notes(parser.parse_args().tag))
    except (OSError, KeyError, ValueError) as error:
        parser.exit(1, f"release check: {error}\n")
