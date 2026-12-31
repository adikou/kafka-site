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

"""Unit tests for scripts/sync_kip_redirects.py."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import sync_kip_redirects as mod


def page(page_id: str, title: str, tinyui: str = "/x/abc123") -> dict:
    return {
        "id": page_id,
        "title": title,
        "_links": {"tinyui": tinyui},
    }


class TestExtractKipNumber(unittest.TestCase):
    def test_standard_titles(self):
        self.assertEqual(mod.extract_kip_number("KIP-500: Replace ZooKeeper", True), (500, 0))
        self.assertEqual(mod.extract_kip_number("KIP 771: KRaft metrics", True), (771, 0))
        self.assertEqual(mod.extract_kip_number("KIP-1 - Remove support", True), (1, 0))
        self.assertEqual(mod.extract_kip_number("kip-1305: Per-Record Context", False), (1305, 2))

    def test_non_kip_pages_ignored(self):
        for title in [
            "drafts",
            "KIP-Template",
            "KIP-NEXT: Something",
            "KIP-DRAFT: Error Handling",
            "KIP-X: Cooperative",
            "KIP-XX: Decouple",
            "KIP-xxx: Cache",
            "KIP-0: Invalid",
            "Old KIP-179 - Old version",
            "Copy of KIP-1139: OAuth",
            "[DRAFT] KIP-821: Nested",
            "Dormant/inactive KIPs",
        ]:
            self.assertIsNone(mod.extract_kip_number(title, True), f"Expected None for {title!r}")
            self.assertIsNone(mod.extract_kip_number(title, False), f"Expected None for {title!r}")

    def test_secondary_direct_child_patterns(self):
        self.assertEqual(
            mod.extract_kip_number("489: Kafka Consumer Record Latency Metric", True),
            (489, 1),
        )
        self.assertEqual(
            mod.extract_kip_number("[DISCARD] KIP-658 Deprecate all setters of Headers", True),
            (658, 1),
        )
        # Secondary patterns should NOT match outside direct children
        self.assertIsNone(mod.extract_kip_number("489: Some random note", False))
        self.assertIsNone(mod.extract_kip_number("[DISCARD] KIP-658 Something", False))


class TestSyncAndResolution(unittest.TestCase):
    def test_direct_child_beats_cql_and_secondary(self):
        direct = [
            page("100", "KIP-500: Canonical", "/x/canon"),
            page("101", "489: Bare title", "/x/bare489"),
            page("102", "[DISCARD] KIP-658 Old", "/x/disc658"),
            page("103", "Copy of KIP-500: Copy", "/x/copy500"),
            page("104", "KIP-NEXT: Draft", "/x/next"),
        ]
        cql = [
            page("200", "KIP-500: Stray duplicate", "/x/stray500"),
            page("201", "KIP-9: SSL Support", "/x/kip9"),
        ]
        resolved, warnings = mod.resolve_candidates(
            direct_children=direct,
            cql_pages=cql,
            base_url=mod.CONFLUENCE_BASE_URL,
            existing_map={},
            get_index_html=lambda: "",
        )
        self.assertEqual(warnings, [])
        self.assertEqual(set(resolved.keys()), {9, 489, 500, 658})
        self.assertEqual(resolved[500].tiny_url, f"{mod.CONFLUENCE_BASE_URL}/x/canon")
        self.assertEqual(resolved[9].tiny_url, f"{mod.CONFLUENCE_BASE_URL}/x/kip9")
        self.assertEqual(resolved[489].tiny_url, f"{mod.CONFLUENCE_BASE_URL}/x/bare489")
        self.assertEqual(resolved[658].tiny_url, f"{mod.CONFLUENCE_BASE_URL}/x/disc658")

    def test_duplicate_disambiguated_by_index_html(self):
        direct = [
            page("1000", "KIP-1300: First page", "/x/first"),
            page("2000", "KIP-1300: Canonical page", "/x/second"),
        ]
        index_html = '<a href="/confluence/spaces/KAFKA/pages/2000/KIP-1300">KIP-1300</a>'
        resolved, warnings = mod.resolve_candidates(
            direct_children=direct,
            cql_pages=[],
            base_url=mod.CONFLUENCE_BASE_URL,
            existing_map={},
            get_index_html=lambda: index_html,
        )
        self.assertEqual(resolved[1300].tiny_url, f"{mod.CONFLUENCE_BASE_URL}/x/second")
        self.assertEqual(len(warnings), 1)
        self.assertIn("index-linked", warnings[0])

    def test_duplicate_falls_back_to_oldest_page_id(self):
        direct = [
            page("340036064", "KIP-1126: Newer", "/x/newer"),
            page("337678724", "KIP-1126: Older", "/x/older"),
        ]
        resolved, warnings = mod.resolve_candidates(
            direct_children=direct,
            cql_pages=[],
            base_url=mod.CONFLUENCE_BASE_URL,
            existing_map={},
            get_index_html=lambda: "",
        )
        self.assertEqual(resolved[1126].tiny_url, f"{mod.CONFLUENCE_BASE_URL}/x/older")
        self.assertEqual(len(warnings), 1)
        self.assertIn("oldest page", warnings[0])

    def test_sync_preserves_existing_and_writes_new(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            out_dir = tmp_path / "kip"
            out_dir.mkdir()
            (out_dir / "_index.md").write_text("---\ntitle: KIPs\n---\n", encoding="utf-8")
            (out_dir / "500.md").write_text(
                '---\ntitle: "KIP-500"\nredirect_to: "https://cwiki.apache.org/confluence/x/existing500"\n---\n',
                encoding="utf-8",
            )

            cache_file = tmp_path / "cache.json"
            cache_file.write_text(
                json.dumps(
                    {
                        "children": [
                            page("50", "KIP-500: Changed on wiki", "/x/new500"),
                            page("51", "KIP-1305: Per-Record Context", "/x/new1305"),
                        ],
                        "cql": [],
                        "index_html": "",
                    }
                ),
                encoding="utf-8",
            )

            summary_file = tmp_path / "summary.md"
            added, updated, warnings = mod.sync(
                output_dir=out_dir,
                from_cache=cache_file,
                summary_file=summary_file,
            )

            self.assertEqual([c.kip_number for c in added], [1305])
            self.assertEqual(updated, [])
            self.assertEqual(len(warnings), 1)
            self.assertIn("preserved", warnings[0])

            # Existing 500.md must be untouched
            self.assertIn("/x/existing500", (out_dir / "500.md").read_text(encoding="utf-8"))
            # New 1305.md must be created
            self.assertEqual(
                (out_dir / "1305.md").read_text(encoding="utf-8"),
                '---\ntitle: "KIP-1305"\nredirect_to: "https://cwiki.apache.org/confluence/x/new1305"\n---\n',
            )
            # Summary written
            summary = summary_file.read_text(encoding="utf-8")
            self.assertIn("KIP-1305", summary)
            self.assertIn("Warnings", summary)

            # With update_existing=True, 500.md is refreshed
            added2, updated2, warnings2 = mod.sync(
                output_dir=out_dir,
                from_cache=cache_file,
                update_existing=True,
            )
            self.assertEqual(added2, [])
            self.assertEqual(len(updated2), 1)
            self.assertEqual(warnings2, [])
            self.assertIn("/x/new500", (out_dir / "500.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
