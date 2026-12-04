"""Post review.json as one pull request review with inline comments.

Reads review.json (written by the pr-reviewer agent) and pr-full.diff (the
whole pull request), keeps the inline comments whose lines are part of that
diff, and posts everything as a single review. GitHub rejects a whole review
when one inline comment points outside the pull request diff, so such findings
go into the review summary instead.

The review body carries a hidden marker with the reviewed commit. The workflow
reads it on the next push to review only the commits added since then.

Environment: GH_TOKEN, REPO, PR, SHA, and REVIEW_BASE when only the commits
since an earlier review were reviewed. Run with --dry-run to print the payload.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys

HUNK = re.compile(r"@@ -\d+(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
SEVERITIES = {"high": "High", "medium": "Medium", "low": "Low"}


def diff_lines(diff: str) -> dict[str, set[int]]:
    """Return, per file, the new-file line numbers that the diff shows."""
    shown: dict[str, set[int]] = {}
    path = None
    old_left = new_left = new_line = 0
    for line in diff.splitlines():
        if old_left > 0 or new_left > 0:
            if line.startswith("\\"):
                continue
            if line.startswith("-"):
                old_left -= 1
            else:
                if path is not None:
                    shown[path].add(new_line)
                new_line += 1
                new_left -= 1
                if not line.startswith("+"):
                    old_left -= 1
            continue
        if line.startswith("+++ "):
            target = line[4:]
            path = target[2:] if target.startswith("b/") else None
            if path is not None:
                shown.setdefault(path, set())
        elif (match := HUNK.match(line)) and path is not None:
            old_left = int(match.group(1) or 1)
            new_line = int(match.group(2))
            new_left = int(match.group(3) or 1)
    return shown


def table_cell(text: str) -> str:
    return " ".join(str(text).split()).replace("|", "\\|")


def inline_body(finding: dict) -> str:
    severity = SEVERITIES.get(str(finding.get("severity", "")).lower(), "Low")
    body = f"**{severity}:** {str(finding['body']).strip()}"
    suggestion = finding.get("suggestion")
    if isinstance(suggestion, str):
        # An empty suggestion block deletes the commented lines.
        code = suggestion.rstrip("\n")
        body += "\n\n```suggestion\n" + (code + "\n" if code else "") + "```"
    return body


def build_payload(review: dict, shown: dict[str, set[int]], sha: str,
                  base: str = "", inline: bool = True) -> dict:
    comments, loose = [], []
    for finding in review.get("findings", []):
        path = finding["path"]
        end = int(finding["line"])
        start = int(finding.get("start_line") or end)
        wanted = set(range(start, end + 1))
        if inline and start <= end and wanted <= shown.get(path, set()):
            comment = {"path": path, "line": end, "side": "RIGHT",
                       "body": inline_body(finding)}
            if start != end:
                comment.update(start_line=start, start_side="RIGHT")
            comments.append(comment)
        else:
            loose.append(finding)

    parts = ["## Pull request overview", ""]
    if base:
        parts += [f"Reviewed the changes since commit `{base[:7]}`.", ""]
    parts.append(str(review["overview"]).strip())
    files = review.get("files", [])
    if files:
        parts += ["", "| File | Description |", "| --- | --- |"]
        parts += [f"| `{table_cell(f['path'])}` | {table_cell(f['summary'])} |"
                  for f in files]
    if loose:
        parts += ["", "### Findings outside the changed lines", ""]
        for finding in loose:
            where = f"`{finding['path']}:{finding['line']}`"
            parts.append(f"- {where} {inline_body(finding)}")
    if not comments and not loose:
        parts += ["", "No issues found."]
    parts += ["", f"<sub>Reviewed commit {sha[:7]}</sub>",
              f"<!-- kiro-reviewed-sha: {sha} -->"]
    return {"commit_id": sha, "event": "COMMENT",
            "body": "\n".join(parts), "comments": comments}


def post(payload: dict, repo: str, pr: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["gh", "api", f"repos/{repo}/pulls/{pr}/reviews", "--input", "-"],
        input=json.dumps(payload), text=True, capture_output=True,
    )


def main() -> int:
    dry_run = "--dry-run" in sys.argv
    sha = os.environ.get("SHA", "0" * 40)
    base = os.environ.get("REVIEW_BASE", "")
    try:
        with open("review.json", encoding="utf-8") as handle:
            review = json.load(handle)
        with open("pr-full.diff", encoding="utf-8") as handle:
            shown = diff_lines(handle.read())
        payload = build_payload(review, shown, sha, base)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"review.json is missing or malformed: {error!r}", file=sys.stderr)
        return 1

    if dry_run:
        print(json.dumps(payload, indent=2))
        return 0

    repo, pr = os.environ["REPO"], os.environ["PR"]
    result = post(payload, repo, pr)
    if result.returncode != 0 and payload["comments"]:
        print(f"Inline review rejected, retrying as summary only:\n{result.stderr}",
              file=sys.stderr)
        result = post(build_payload(review, shown, sha, base, inline=False), repo, pr)
    if result.returncode != 0:
        print(result.stderr, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
