#!/usr/bin/env python3
"""Offline tests for changelog_release_notes.py (run by build.yml)."""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import changelog_release_notes as subject  # noqa: E402

CHANGELOG = """# 0.58.2-public [2026-08-05]

### Features
- added a command

### Fixes
- fixed a command

# 0.57.0-public [2026-06-03]
### Features
- older feature

# 0.48.0-public [2024-07-22]
- no sub headings here

# 0.51.0-empty [2026-01-01]

# 0.29.x
- series notes
"""


class CandidatesTest(unittest.TestCase):
    def test_prefers_exact_then_public_suffix(self):
        self.assertEqual(subject.tag_candidates("v0.58.2-public")[0], "0.58.2-public")
        self.assertIn("0.58.2", subject.tag_candidates("v0.58.2-public"))

    def test_plain_tag_falls_back_to_public_heading(self):
        self.assertEqual(subject.tag_candidates("v0.48.0"), ["0.48.0", "0.48.0-public"])

    def test_rc_suffix_stripped(self):
        self.assertIn("0.51.0-public", subject.tag_candidates("v0.51.0-public.rc0"))

    def test_only_leading_v_is_stripped(self):
        self.assertEqual(subject.tag_candidates("volume-1.0")[0], "volume-1.0")


class SectionTest(unittest.TestCase):
    def setUp(self):
        self.lines = CHANGELOG.splitlines(True)

    def test_heading_date_is_not_part_of_the_version(self):
        hit = subject.find_section("v0.57.0-public", self.lines)
        self.assertEqual(hit[1], "0.57.0-public [2026-06-03]")

    def test_series_heading_does_not_swallow_a_specific_tag(self):
        self.assertIsNone(subject.find_section("v0.29.1", self.lines))
        self.assertEqual(subject.find_section("v0.29.x", self.lines)[1], "0.29.x")


class MainTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.changelog = os.path.join(self.tmp, "CHANGELOG.md")
        with open(self.changelog, "w", encoding="utf-8") as handle:
            handle.write(CHANGELOG)
        self.out = os.path.join(self.tmp, "release-notes.md")

    def run_main(self, tag, extra=()):
        return subject.main(["--tag", tag, "--changelog", self.changelog,
                             "--output", self.out] + list(extra))

    def read(self):
        with open(self.out, encoding="utf-8") as handle:
            return handle.read()

    def test_writes_the_section_verbatim_including_its_heading(self):
        self.assertEqual(self.run_main("v0.58.2-public"), 0)
        self.assertEqual(self.read(),
                         "# 0.58.2-public [2026-08-05]\n"
                         "\n"
                         "### Features\n"
                         "- added a command\n"
                         "\n"
                         "### Fixes\n"
                         "- fixed a command\n")

    def test_section_stops_at_the_next_level_one_heading(self):
        self.run_main("v0.48.0")
        self.assertEqual(self.read(), "# 0.48.0-public [2024-07-22]\n- no sub headings here\n")

    def test_missing_tag_fails_without_writing_a_body(self):
        self.assertEqual(self.run_main("v0.99.9-public"), 1)
        self.assertFalse(os.path.exists(self.out))

    def test_allow_missing_writes_a_placeholder(self):
        self.assertEqual(self.run_main("v0.99.9-public", ["--allow-missing"]), 0)
        self.assertIn("v0.99.9-public", self.read())

    def test_empty_section_counts_as_missing(self):
        self.assertEqual(self.run_main("v0.51.0-empty"), 1)
        self.assertFalse(os.path.exists(self.out))

    def test_missing_changelog_file_fails(self):
        rc = subject.main(["--tag", "v0.58.2-public",
                           "--changelog", os.path.join(self.tmp, "nope.md"),
                           "--output", self.out])
        self.assertEqual(rc, 1)


if __name__ == "__main__":
    unittest.main()
