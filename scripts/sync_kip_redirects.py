#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Sync stable Hugo redirect pages for Apache Kafka KIPs from Confluence.

Walks the Confluence REST API page tree under the root "Kafka Improvement Proposals"
page (ID 50859233) and falls back to a space-level CQL search to catch any KIP pages
created outside the root tree. For each KIP, generates a minimal Hugo Markdown redirect
page at ``content/en/kip/<number>.md`` pointing to the page's stable Confluence TinyLink
(``https://cwiki.apache.org/confluence/x/<key>``).

Existing redirect files are preserved by default so established short URLs cannot be
silently overwritten or deleted by transient wiki issues. Pass ``--update-existing`` to
explicitly refresh changed targets.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

CONFLUENCE_BASE_URL = "https://cwiki.apache.org/confluence"
KIP_ROOT_PAGE_ID = "50859233"
PAGE_LIMIT = 200
USER_AGENT = "apache-kafka-site-kip-sync/1.0 (+https://github.com/apache/kafka-site)"

# Primary match: standard KIP title prefix, e.g. "KIP-500: ...", "KIP 771: ...", "KIP-1 - ..."
PRIMARY_KIP_RE = re.compile(r"^\s*KIP[\s\-_:]+(\d+)\b", re.IGNORECASE)

# Secondary matches (only applied to direct children of the root KIP page, and only if
# no primary match claims the same KIP number):
#   - "[DISCARD] KIP-658 ..." / "[DISCARDED] KIP-658 ..."
#   - "489: Kafka Consumer Record Latency Metric"
DISCARD_KIP_RE = re.compile(r"^\s*\[DISCARD(?:ED)?\]\s*KIP[\s\-_:]+(\d+)\b", re.IGNORECASE)
BARE_NUM_KIP_RE = re.compile(r"^\s*(\d+)\s*:\s*\S+")

TINYUI_RE = re.compile(r"^/x/[A-Za-z0-9_-]+$")
REDIRECT_TO_RE = re.compile(r'^redirect_to:\s*"?([^"\n]+)"?\s*$', re.MULTILINE)


@dataclass(frozen=True)
class KipCandidate:
    kip_number: int
    page_id: str
    title: str
    tiny_url: str
    priority: int  # Lower is better: 0=direct+primary, 1=direct+secondary, 2=cql+primary


def fetch_json(url: str, timeout: int = 30, retries: int = 4) -> dict:
    """GET a JSON endpoint with exponential backoff on transient failures."""
    last_err: Optional[Exception] = None
    for attempt in range(retries):
        req = urllib.request.Request(
            url,
            headers={
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            last_err = err
            if err.code not in (429, 500, 502, 503, 504) or attempt + 1 == retries:
                raise
        except (urllib.error.URLError, TimeoutError) as err:
            last_err = err
            if attempt + 1 == retries:
                raise
        time.sleep(2 ** attempt)
    raise RuntimeError(f"Failed to fetch {url}: {last_err}")


def fetch_paginated(base_url: str, endpoint: str, timeout: int = 30) -> List[dict]:
    """Fetch all pages of a Confluence REST API paginated collection."""
    results: List[dict] = []
    next_url: Optional[str] = f"{base_url.rstrip('/')}{endpoint}"
    seen_urls = set()

    while next_url:
        if next_url in seen_urls:
            break
        seen_urls.add(next_url)

        data = fetch_json(next_url, timeout=timeout)
        batch = data.get("results", [])
        results.extend(batch)

        nxt = (data.get("_links") or {}).get("next")
        if nxt:
            if nxt.startswith("http://") or nxt.startswith("https://"):
                next_url = nxt
            else:
                next_url = f"{base_url.rstrip('/')}{nxt}"
        else:
            next_url = None

    return results


def fetch_root_children(base_url: str, root_page_id: str, timeout: int = 30) -> List[dict]:
    """Fetch all direct child pages of the root KIP Confluence page."""
    return fetch_paginated(
        base_url,
        f"/rest/api/content/{root_page_id}/child/page?limit={PAGE_LIMIT}",
        timeout=timeout,
    )


def fetch_cql_kips(base_url: str, timeout: int = 30) -> List[dict]:
    """Fetch pages in the KAFKA Confluence space whose title contains 'KIP-'."""
    cql = urllib.parse.quote('space=KAFKA and type=page and title ~ "KIP-"')
    return fetch_paginated(
        base_url,
        f"/rest/api/content/search?cql={cql}&limit={PAGE_LIMIT}",
        timeout=timeout,
    )


def fetch_index_html(base_url: str, root_page_id: str, timeout: int = 30) -> str:
    """Fetch the rendered HTML of the root KIP index page (for duplicate disambiguation)."""
    data = fetch_json(
        f"{base_url.rstrip('/')}/rest/api/content/{root_page_id}?expand=body.view",
        timeout=timeout,
    )
    return ((data.get("body") or {}).get("view") or {}).get("value", "")


def extract_kip_number(title: str, is_direct_child: bool) -> Optional[Tuple[int, int]]:
    """Extract (kip_number, priority) from a Confluence page title, or None if not a KIP.

    Priority values:
      0: direct child with standard "KIP-<N>" prefix
      1: direct child with "[DISCARD] KIP-<N>" or "<N>: <title>" prefix
      2: space-wide CQL match with standard "KIP-<N>" prefix
    """
    m = PRIMARY_KIP_RE.match(title)
    if m:
        num = int(m.group(1))
        if num > 0:
            return num, (0 if is_direct_child else 2)
        return None

    if is_direct_child:
        for pat in (DISCARD_KIP_RE, BARE_NUM_KIP_RE):
            m = pat.match(title)
            if m:
                num = int(m.group(1))
                if num > 0:
                    return num, 1

    return None


def make_candidate(page: dict, base_url: str, is_direct_child: bool) -> Optional[KipCandidate]:
    """Build a KipCandidate from a Confluence page object, or None if not applicable."""
    title = (page.get("title") or "").strip()
    page_id = str(page.get("id") or "").strip()
    tinyui = ((page.get("_links") or {}).get("tinyui") or "").strip()

    if not title or not page_id or not TINYUI_RE.match(tinyui):
        return None

    parsed = extract_kip_number(title, is_direct_child=is_direct_child)
    if parsed is None:
        return None

    kip_num, priority = parsed
    tiny_url = f"{base_url.rstrip('/')}{tinyui}"
    return KipCandidate(
        kip_number=kip_num,
        page_id=page_id,
        title=title,
        tiny_url=tiny_url,
        priority=priority,
    )


def _page_linked_in_index(candidate: KipCandidate, index_html: str) -> bool:
    """Return True if the KIP index page HTML appears to link to this candidate page."""
    if not index_html:
        return False
    # Check by page ID (covers /pages/<id>/... and viewpage.action?pageId=<id>)
    if re.search(rf"(?:/pages/|pageId=){re.escape(candidate.page_id)}\b", index_html):
        return True
    # Check by tinyui path
    tiny_path = urllib.parse.urlparse(candidate.tiny_url).path
    if tiny_path and tiny_path in index_html:
        return True
    # Check by display/KAFKA/<title> URL (encoded or partially encoded)
    encoded_title = urllib.parse.quote_plus(candidate.title)
    encoded_colon = encoded_title.replace("%3A", ":")
    for variant in (encoded_title, encoded_colon):
        if f"/display/KAFKA/{variant}" in index_html:
            return True
    return False


def resolve_candidates(
    direct_children: Sequence[dict],
    cql_pages: Sequence[dict],
    base_url: str,
    existing_map: Dict[int, str],
    get_index_html,
    update_existing: bool = False,
) -> Tuple[Dict[int, KipCandidate], List[str]]:
    """Resolve Confluence pages into a unique KIP number -> KipCandidate mapping.

    Returns (resolved_map, warnings).
    """
    grouped: Dict[int, Dict[str, KipCandidate]] = defaultdict(dict)

    for page in direct_children:
        cand = make_candidate(page, base_url=base_url, is_direct_child=True)
        if cand is not None:
            grouped[cand.kip_number][cand.page_id] = cand

    for page in cql_pages:
        cand = make_candidate(page, base_url=base_url, is_direct_child=False)
        if cand is not None and cand.page_id not in grouped[cand.kip_number]:
            grouped[cand.kip_number][cand.page_id] = cand

    resolved: Dict[int, KipCandidate] = {}
    warnings: List[str] = []
    index_html_cache: Optional[str] = None

    for kip_num in sorted(grouped):
        candidates = list(grouped[kip_num].values())
        best_priority = min(c.priority for c in candidates)
        top = [c for c in candidates if c.priority == best_priority]

        if len(top) == 1:
            resolved[kip_num] = top[0]
            continue

        # If this KIP already exists in git and we aren't updating existing entries,
        # keep the matching candidate (if still present) without needing disambiguation.
        if not update_existing and kip_num in existing_map:
            existing_url = existing_map[kip_num]
            matched = [c for c in top if c.tiny_url == existing_url]
            if matched:
                resolved[kip_num] = matched[0]
                continue

        # Multiple pages claim the same KIP number at the same priority.
        # Disambiguate using links on the root KIP index page, then oldest page ID.
        if index_html_cache is None:
            index_html_cache = get_index_html()

        linked = [c for c in top if _page_linked_in_index(c, index_html_cache)]
        if len(linked) == 1:
            chosen = linked[0]
            others = ", ".join(f"{c.page_id} ({c.title!r})" for c in top if c.page_id != chosen.page_id)
            warnings.append(
                f"KIP-{kip_num}: multiple Confluence pages found; selected index-linked page "
                f"{chosen.page_id} ({chosen.tiny_url}) over {others}"
            )
            resolved[kip_num] = chosen
        else:
            pool = linked if linked else top
            pool.sort(key=lambda c: int(c.page_id))
            chosen = pool[0]
            others = ", ".join(f"{c.page_id} ({c.title!r})" for c in top if c.page_id != chosen.page_id)
            warnings.append(
                f"KIP-{kip_num}: ambiguous duplicate Confluence pages; selected oldest page "
                f"{chosen.page_id} ({chosen.tiny_url}) over {others}"
            )
            resolved[kip_num] = chosen

    return resolved, warnings


def load_existing_redirects(output_dir: Path) -> Dict[int, str]:
    """Read existing numeric <N>.md redirect files from output_dir."""
    existing: Dict[int, str] = {}
    if not output_dir.exists():
        return existing

    for path in sorted(output_dir.iterdir()):
        if not path.is_file() or path.suffix != ".md":
            continue
        if not path.stem.isdigit():
            continue
        kip_num = int(path.stem)
        text = path.read_text(encoding="utf-8")
        m = REDIRECT_TO_RE.search(text)
        if m:
            existing[kip_num] = m.group(1).strip()
    return existing


def render_redirect_markdown(kip_number: int, tiny_url: str) -> str:
    """Render the Hugo Markdown redirect stub for a KIP."""
    return (
        "---\n"
        f'title: "KIP-{kip_number}"\n'
        f'redirect_to: "{tiny_url}"\n'
        "---\n"
    )


def format_summary(
    added: Sequence[KipCandidate],
    updated: Sequence[Tuple[KipCandidate, str]],
    warnings: Sequence[str],
    total_kips: int,
) -> str:
    """Format a Markdown summary suitable for PR descriptions and GitHub job summaries."""
    lines: List[str] = []
    lines.append("## KIP Redirect Sync Summary")
    lines.append("")
    lines.append(f"- **New KIP redirects added**: {len(added)}")
    lines.append(f"- **Existing KIP redirects updated**: {len(updated)}")
    lines.append(f"- **Total KIP redirects tracked**: {total_kips}")
    lines.append("")

    if added:
        lines.append("### Added KIPs")
        lines.append("")
        lines.append("| KIP | Title | Target |")
        lines.append("| --- | --- | --- |")
        max_rows = 50
        for cand in added[:max_rows]:
            safe_title = cand.title.replace("|", "\\|")
            lines.append(f"| [KIP-{cand.kip_number}](https://kafka.apache.org/kip/{cand.kip_number}) | {safe_title} | {cand.tiny_url} |")
        if len(added) > max_rows:
            lines.append(f"| … | *{len(added) - max_rows} additional KIPs omitted* | |")
        lines.append("")

    if updated:
        lines.append("### Updated KIPs")
        lines.append("")
        lines.append("| KIP | Previous Target | New Target |")
        lines.append("| --- | --- | --- |")
        for cand, prev in updated:
            lines.append(f"| KIP-{cand.kip_number} | {prev} | {cand.tiny_url} |")
        lines.append("")

    if warnings:
        lines.append("### Warnings")
        lines.append("")
        for w in warnings:
            lines.append(f"- {w}")
        lines.append("")

    return "\n".join(lines)


def sync(
    output_dir: Path,
    base_url: str = CONFLUENCE_BASE_URL,
    root_page_id: str = KIP_ROOT_PAGE_ID,
    timeout: int = 30,
    dry_run: bool = False,
    update_existing: bool = False,
    skip_cql: bool = False,
    from_cache: Optional[Path] = None,
    summary_file: Optional[Path] = None,
) -> Tuple[List[KipCandidate], List[Tuple[KipCandidate, str]], List[str]]:
    """Run a full KIP redirect sync and return (added, updated, warnings)."""
    existing = load_existing_redirects(output_dir)

    if from_cache is not None:
        cached = json.loads(from_cache.read_text(encoding="utf-8"))
        direct_children = cached.get("children", [])
        cql_pages = [] if skip_cql else cached.get("cql", [])
        index_html_loader = lambda: cached.get("index_html", "")
    else:
        direct_children = fetch_root_children(base_url, root_page_id, timeout=timeout)
        cql_pages = [] if skip_cql else fetch_cql_kips(base_url, timeout=timeout)
        index_html_loader = lambda: fetch_index_html(base_url, root_page_id, timeout=timeout)

    resolved, warnings = resolve_candidates(
        direct_children=direct_children,
        cql_pages=cql_pages,
        base_url=base_url,
        existing_map=existing,
        get_index_html=index_html_loader,
        update_existing=update_existing,
    )

    added: List[KipCandidate] = []
    updated: List[Tuple[KipCandidate, str]] = []

    if not dry_run:
        output_dir.mkdir(parents=True, exist_ok=True)

    for kip_num, cand in sorted(resolved.items()):
        if kip_num not in existing:
            added.append(cand)
            if not dry_run:
                (output_dir / f"{kip_num}.md").write_text(
                    render_redirect_markdown(kip_num, cand.tiny_url),
                    encoding="utf-8",
                )
        elif existing[kip_num] != cand.tiny_url:
            if update_existing:
                updated.append((cand, existing[kip_num]))
                if not dry_run:
                    (output_dir / f"{kip_num}.md").write_text(
                        render_redirect_markdown(kip_num, cand.tiny_url),
                        encoding="utf-8",
                    )
            else:
                warnings.append(
                    f"KIP-{kip_num}: existing target {existing[kip_num]} differs from Confluence "
                    f"{cand.tiny_url} (preserved; pass --update-existing to overwrite)"
                )

    total_kips = len(set(existing.keys()) | set(resolved.keys()))
    summary_md = format_summary(added, updated, warnings, total_kips=total_kips)

    if summary_file is not None:
        summary_file.parent.mkdir(parents=True, exist_ok=True)
        summary_file.write_text(summary_md, encoding="utf-8")

    return added, updated, warnings


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Generate Hugo redirect pages in content/en/kip/ from Apache Kafka Confluence KIPs."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=repo_root / "content" / "en" / "kip",
        help="Directory where <kip_number>.md redirect files are written (default: content/en/kip).",
    )
    parser.add_argument(
        "--base-url",
        default=CONFLUENCE_BASE_URL,
        help=f"Confluence base URL (default: {CONFLUENCE_BASE_URL}).",
    )
    parser.add_argument(
        "--root-page-id",
        default=KIP_ROOT_PAGE_ID,
        help=f"Confluence page ID of the root KIP page (default: {KIP_ROOT_PAGE_ID}).",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=30,
        help="HTTP request timeout in seconds (default: 30).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and compute changes without writing any files.",
    )
    parser.add_argument(
        "--update-existing",
        action="store_true",
        help="Overwrite existing redirect files if Confluence resolves to a different TinyLink.",
    )
    parser.add_argument(
        "--skip-cql",
        action="store_true",
        help="Only inspect direct children of the root KIP page (skip KAFKA space CQL fallback).",
    )
    parser.add_argument(
        "--from-cache",
        type=Path,
        default=None,
        help="Read Confluence API payload from a local JSON file instead of hitting the network.",
    )
    parser.add_argument(
        "--summary-file",
        type=Path,
        default=None,
        help="Write a Markdown summary of changes to this file.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    added, updated, warnings = sync(
        output_dir=args.output_dir,
        base_url=args.base_url,
        root_page_id=args.root_page_id,
        timeout=args.timeout,
        dry_run=args.dry_run,
        update_existing=args.update_existing,
        skip_cql=args.skip_cql,
        from_cache=args.from_cache,
        summary_file=args.summary_file,
    )

    prefix = "[dry-run] " if args.dry_run else ""
    print(f"{prefix}Added {len(added)} KIP redirect(s), updated {len(updated)}, {len(warnings)} warning(s).")
    for cand in added[:20]:
        print(f"  + KIP-{cand.kip_number} -> {cand.tiny_url} ({cand.title})")
    if len(added) > 20:
        print(f"  ... and {len(added) - 20} more")
    for cand, prev in updated:
        print(f"  ~ KIP-{cand.kip_number}: {prev} -> {cand.tiny_url}")
    for w in warnings:
        print(f"WARNING: {w}", file=sys.stderr)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
