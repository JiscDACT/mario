"""Fail if files contain secrets, local paths or personal/corporate information.

Mario is public and published to PyPI. Usage: python scripts/check_public_repo.py FILE...

Add `pii: allow` in a comment on a line to accept it deliberately (for example the package author email).
Extra terms to reject, such as internal project names, go in `.git/info/pii-denylist` (one per line,
case-insensitive). That file is never committed, so the terms stay out of the public repository.
"""
import re
import subprocess
import sys
from pathlib import Path

ALLOW_MARKER = "pii: allow"
THIS_FILE = Path(__file__).resolve()

PATTERNS = [
    ("AWS access key", re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("AWS secret key", re.compile(r"aws_secret_access_key\s*[=:]\s*['\"][A-Za-z0-9/+=]{20,}['\"]", re.IGNORECASE)),
    ("private key", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("token", re.compile(r"\b(ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|xox[bp]-[A-Za-z0-9-]{10,})")),
    ("hard-coded credential",
     re.compile(r"(password|passwd|secret|token|api[_-]?key)\s*[=:]\s*['\"][^'\"\s]{8,}['\"]", re.IGNORECASE)),
    ("local path", re.compile(r"(/Users/[A-Za-z0-9_.-]+|/home/[A-Za-z0-9_.-]+|[A-Za-z]:\\Users\\[A-Za-z0-9_.-]+)")),
    ("email address",
     re.compile(r"[A-Za-z0-9._%+-]+@(?!example\.(com|org)\b|users\.noreply\.github\.com\b)"
                r"[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")),
    ("AWS account ID in ARN", re.compile(r"arn:aws[a-z-]*:[a-z0-9-]*:[a-z0-9-]*:\d{12}")),
    ("S3 bucket", re.compile(r"s3://(?!dummy\b|example\b|bucket\b)[a-z0-9]")),
    ("organisation domain", re.compile(r"jisc\.ac\.uk", re.IGNORECASE)),
    ("internal hostname", re.compile(r"\b[a-z0-9-]+(\.[a-z0-9-]+)*\.(internal|corp|intranet)\b", re.IGNORECASE)),
    ("private IP address",
     re.compile(r"(?<![\d.])(10\.\d{1,3}|172\.(1[6-9]|2\d|3[01])|192\.168)\.\d{1,3}\.\d{1,3}(?![\d.])")),
]


def denylist():
    try:
        git_dir = subprocess.run(["git", "rev-parse", "--git-dir"], capture_output=True, text=True,
                                 check=True).stdout.strip()
        path = Path(git_dir) / "info" / "pii-denylist"
        terms = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    except (subprocess.CalledProcessError, OSError):
        return []
    return [re.compile(re.escape(t.strip()), re.IGNORECASE) for t in terms if t.strip() and not t.startswith("#")]


def check(path, extra):
    problems = []
    try:
        text = path.read_text(encoding="utf-8")
    except (UnicodeDecodeError, OSError):
        return problems
    for number, line in enumerate(text.splitlines(), start=1):
        if ALLOW_MARKER in line:
            continue
        for label, pattern in PATTERNS:
            if pattern.search(line):
                problems.append(f"{path}:{number}: {label}")
        for pattern in extra:
            if pattern.search(line):
                problems.append(f"{path}:{number}: term from .git/info/pii-denylist")
    return problems


def main(files):
    extra = denylist()
    problems = []
    for name in files:
        path = Path(name)
        if path.is_file() and path.resolve() != THIS_FILE:
            problems.extend(check(path, extra))
    for problem in problems:
        print(problem)
    if problems:
        print(f"{len(problems)} problem(s). Remove them, or add '{ALLOW_MARKER}' to a line that is deliberate.")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
