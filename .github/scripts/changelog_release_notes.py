#!/usr/bin/env python3
"""Build the GitHub Release body for a tag out of CHANGELOG.md.

release.yml runs this right after checkout and hands the result to
ncipollo/release-action through ``bodyPath``. Without it, every tag push
publishes a release with an empty body: the workflow passes no body and never
reads CHANGELOG.md.

A section is the block that starts at the level-1 heading whose version matches
the tag -- with or without the leading ``v`` and with or without the
``-public`` suffix -- and ends before the next level-1 heading. The block is
written out verbatim, heading line included.

Usage:
    python3 changelog_release_notes.py \
        --tag v0.58.2-public \
        --changelog CHANGELOG.md \
        --output "$RUNNER_TEMP/release-notes.md"
"""

import argparse
import os
import re
import sys

HEADING_RE = re.compile(r"^#(?!#)[ \t]*(.*?)[ \t]*$")
DATE_SUFFIX_RE = re.compile(r"[ \t]*\[[^\]]*\][ \t]*$")
PUBLIC_SUFFIX_RE = re.compile(r"-public(\.[.a-z0-9-]+)?$", re.IGNORECASE)
PRE_RELEASE_RE = re.compile(r"[.-](rc|beta|alpha)[._-]?\d+$", re.IGNORECASE)


def heading_version(text):
    """'0.57.0-public [2026-06-03]' -> '0.57.0-public'."""
    return DATE_SUFFIX_RE.sub("", text).strip().lower()


def tag_candidates(tag):
    """Version spellings a tag can stand for, most specific first."""
    version = tag.strip()
    if version[:1].lower() == "v" and version[1:2].isdigit():
        version = version[1:]
    stems = []
    for value in (version, PRE_RELEASE_RE.sub("", version)):
        if value and value not in stems:
            stems.append(value)
    candidates = []
    for stem in stems:
        for value in (stem, PUBLIC_SUFFIX_RE.sub("", stem)):
            if value and value not in candidates:
                candidates.append(value)
        if not PUBLIC_SUFFIX_RE.search(stem):
            candidates.append(stem + "-public")
    return candidates


def parse_sections(lines):
    """[(line_index, heading_text, section_lines)] for every level-1 heading."""
    starts = [i for i, line in enumerate(lines) if HEADING_RE.match(line)]
    sections = []
    for position, start in enumerate(starts):
        end = starts[position + 1] if position + 1 < len(starts) else len(lines)
        heading = HEADING_RE.match(lines[start]).group(1)
        sections.append((start, heading, lines[start:end]))
    return sections


def find_section(tag, lines):
    index = {}
    for start, heading, block in parse_sections(lines):
        index.setdefault(heading_version(heading), (start, heading, block))
    for candidate in tag_candidates(tag):
        hit = index.get(candidate.lower())
        if hit is not None:
            return hit
    return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tag", required=True, help="git tag being released, e.g. v0.58.2-public")
    parser.add_argument("--changelog", default="CHANGELOG.md", help="changelog file to read")
    parser.add_argument("--output", required=True, help="file to write the release body to")
    parser.add_argument(
        "--allow-missing",
        action="store_true",
        help="write a placeholder body instead of failing when no section matches",
    )
    args = parser.parse_args(argv)

    if not os.path.isfile(args.changelog):
        print("error: %s not found (run this step after actions/checkout)" % args.changelog,
              file=sys.stderr)
        return 1

    with open(args.changelog, encoding="utf-8") as handle:
        lines = handle.readlines()

    section = find_section(args.tag, lines)
    body = None
    if section is not None:
        start, heading, block = section
        text = "".join(block).rstrip("\n") + "\n"
        if len(text.splitlines()) > 1:
            body = (start, heading, text)
        else:
            print("warning: tag=%s matched %s at line %d but that section is empty"
                  % (args.tag, args.changelog, start + 1), file=sys.stderr)

    out_dir = os.path.dirname(os.path.abspath(args.output))
    if out_dir and not os.path.isdir(out_dir):
        os.makedirs(out_dir)

    if body is not None:
        start, heading, text = body
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text)
        print("release notes: tag=%s heading=%r changelog_line=%d bytes=%d -> %s"
              % (args.tag, heading, start + 1, len(text.encode("utf-8")), args.output))
        return 0

    if args.allow_missing:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write("No CHANGELOG.md section was found for `%s`. See CHANGELOG.md in this "
                         "repository for the release history.\n" % args.tag)
        print("warning: no CHANGELOG.md section matched tag=%s, wrote a placeholder body"
              % args.tag, file=sys.stderr)
        return 0

    known = ", ".join(heading for _, heading, _ in parse_sections(lines)[:5]) or "(none)"
    print("error: no non-empty CHANGELOG.md section matches tag=%s (tried: %s)"
          % (args.tag, ", ".join(tag_candidates(args.tag))), file=sys.stderr)
    print("       newest headings in %s: %s" % (args.changelog, known), file=sys.stderr)
    print("       add the section for this version, or pass --allow-missing to publish anyway",
          file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
