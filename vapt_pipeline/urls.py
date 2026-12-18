"""Normalize the many ways a GitHub repo URL shows up in a list into one canonical form."""
from __future__ import annotations

import csv
import io
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

# Same character classes loop-defensive's GH_REPO regex accepts.
_PATTERNS = [
    re.compile(r"^(?:https?://)?(?:www\.)?github\.com/(?P<o>[\w.-]+)/(?P<n>[\w.-]+?)(?:\.git)?(?:/tree/(?P<ref>\S+?))?/?(?:[?#].*)?$", re.I),
    re.compile(r"^git@github\.com:(?P<o>[\w.-]+)/(?P<n>[\w.-]+?)(?:\.git)?/?$", re.I),
    re.compile(r"^(?P<o>[\w.-]+)/(?P<n>[\w.-]+?)(?:\.git)?$"),
]
# Deeper GitHub links (blob/, issues/, pulls ...) still name the repo.
_DEEP = re.compile(r"^(?:https?://)?(?:www\.)?github\.com/(?P<o>[\w.-]+)/(?P<n>[\w.-]+)/(?:blob|issues|pull|pulls|commit|releases|actions|wiki)\b", re.I)
_RESERVED_OWNERS = {"orgs", "topics", "settings", "marketplace", "sponsors", "apps", "features", "collections"}


@dataclass(frozen=True)
class Repo:
    owner: str
    name: str
    ref: str | None = None

    @property
    def key(self) -> str:
        """Dedup key: GitHub names are case-insensitive."""
        return f"{self.owner}/{self.name}".lower()

    @property
    def url(self) -> str:
        return f"https://github.com/{self.owner}/{self.name}"

    @property
    def clone_url(self) -> str:
        return f"{self.url}.git"

    @property
    def slug(self) -> str:
        return f"{self.owner}-{self.name}".lower()


def parse(raw: str) -> Repo | None:
    s = raw.strip().strip('"').strip("'")
    if not s or s.startswith("#"):
        return None
    for pat in _PATTERNS:
        m = pat.match(s)
        if m:
            break
    else:
        m = _DEEP.match(s)
        if not m:
            return None
    owner, name = m.group("o"), m.group("n")
    if owner.lower() in _RESERVED_OWNERS or name in {".", ".."}:
        return None
    ref = m.groupdict().get("ref")
    return Repo(owner, name, ref or None)


def read_urls(path: Path) -> Iterator[str]:
    """Yield raw URL strings from .txt (one per line), .csv (column url/repo/repo_url or first col) or .jsonl."""
    opener = open
    if path.suffix == ".gz":
        import gzip

        opener = gzip.open  # type: ignore[assignment]
    stem_suffix = Path(path.stem).suffix if path.suffix == ".gz" else path.suffix
    with opener(path, "rt", encoding="utf-8", errors="replace") as fh:  # type: ignore[operator]
        if stem_suffix == ".jsonl":
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, str):
                    yield obj
                elif isinstance(obj, dict):
                    for k in ("url", "repo_url", "repo", "html_url", "full_name"):
                        if obj.get(k):
                            yield str(obj[k])
                            break
        elif stem_suffix == ".csv":
            head = fh.readline()
            cols = next(csv.reader(io.StringIO(head)))
            lower = [c.strip().lower() for c in cols]
            idx = next((lower.index(c) for c in ("url", "repo_url", "repo", "html_url", "full_name") if c in lower), None)
            if idx is None:  # no header: first line is data
                idx = 0
                yield cols[0]
            for row in csv.reader(fh):
                if len(row) > idx:
                    yield row[idx]
        else:
            for line in fh:
                yield line
