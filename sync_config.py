"""Synchronise the configuration of the demo from a single source of truth.

  data/reference.json ("thresholds")  + 08-flink-sql-pipeline.tmpl.yaml
        -> 08-flink-sql-pipeline.yaml        (Flink SQL with the thresholds filled in)
  console/{app.py,pipeline_solver.py,index.html,app.js} + data/reference.json
        -> embedded copies in 09-operator-console.yaml
  console/leak_confirmed.jpg
        -> base64 in the binaryData ConfigMap "operator-console-assets" of 09-operator-console.yaml

Usage:
  python sync_config.py          rewrite the generated files
  python sync_config.py --check  only report differences (exit code 1 if any)

After a threshold change: run this script, then `oc apply -f 08-flink-sql-pipeline.yaml`
(and 09) and restart the Flink CEP jobs (see README).
"""
import base64
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REFERENCE = ROOT / "data" / "reference.json"
SQL_TEMPLATE = ROOT / "08-flink-sql-pipeline.tmpl.yaml"
SQL_OUTPUT = ROOT / "08-flink-sql-pipeline.yaml"
CONSOLE_YAML = ROOT / "09-operator-console.yaml"
# ConfigMap key in 09 -> source file
EMBEDDED = {
    "app.py": ROOT / "console" / "app.py",
    "pipeline_solver.py": ROOT / "console" / "pipeline_solver.py",
    "rules.py": ROOT / "console" / "rules.py",
    "index.html": ROOT / "console" / "index.html",
    "app.js": ROOT / "console" / "app.js",
    "reference.json": REFERENCE,
}
# binaryData key in 09 -> source file (binary, embedded as base64)
EMBEDDED_BINARY = {
    "leak_confirmed.jpg": ROOT / "console" / "leak_confirmed.jpg",
}
TOKEN_RE = re.compile(r"\{\{(\w+)\}\}")


def _read(path):
    return path.read_text(encoding="utf-8").lstrip("\ufeff").replace("\r\n", "\n")


def _write(path, text):
    path.write_bytes(text.encode("utf-8"))        # LF, no BOM


def _fmt(value):
    return str(value)


def load_thresholds():
    thresholds = json.loads(_read(REFERENCE))["thresholds"]
    values = {k: v for k, v in thresholds.items() if isinstance(v, (int, float))}
    values["imbalance_ratio"] = round(values["imbalance_pct"] / 100.0, 6)
    values["rolling_n_minus_1"] = int(values["rolling_n"]) - 1
    return values


def render_sql():
    values = load_thresholds()

    def sub(m):
        if m.group(1) not in values:
            raise SystemExit("unknown threshold in template: " + m.group(1))
        return _fmt(values[m.group(1)])

    return TOKEN_RE.sub(sub, _read(SQL_TEMPLATE))


def embed(yaml_text, key, source_text):
    """Replace the block-scalar content of `    <key>: |` (4-space key, 6-space content)."""
    lines = yaml_text.split("\n")
    start = next((i for i, l in enumerate(lines) if l == "    %s: |" % key), None)
    if start is None:
        raise SystemExit("key not found in %s: %s" % (CONSOLE_YAML.name, key))
    end = start + 1
    while end < len(lines) and (lines[end] == "" or lines[end].startswith("      ")):
        end += 1
    # keep the blank lines that separate this block from the next key / document
    while end > start + 1 and lines[end - 1] == "":
        end -= 1
    body = source_text.rstrip("\n").split("\n")
    new = [("      " + l) if l.strip() else "" for l in body]
    return "\n".join(lines[:start + 1] + new + lines[end:])


def embed_binary(yaml_text, key, source_path):
    """Replace the one-line base64 value of `  <key>: ...` (2-space key, binaryData ConfigMap)."""
    pattern = re.compile(r"^  %s: .*$" % re.escape(key), re.MULTILINE)
    if not pattern.search(yaml_text):
        raise SystemExit("binary key not found in %s: %s" % (CONSOLE_YAML.name, key))
    b64 = base64.b64encode(source_path.read_bytes()).decode("ascii")
    return pattern.sub(lambda _m: "  %s: %s" % (key, b64), yaml_text, count=1)


def main():
    check = "--check" in sys.argv[1:]
    targets = {SQL_OUTPUT: render_sql()}
    console = _read(CONSOLE_YAML)
    for key, src in EMBEDDED.items():
        console = embed(console, key, _read(src))
    for key, src in EMBEDDED_BINARY.items():
        console = embed_binary(console, key, src)
    targets[CONSOLE_YAML] = console

    differences = 0
    for path, text in targets.items():
        current = _read(path) if path.exists() else None
        if current == text:
            print("up to date : " + path.name)
            continue
        differences += 1
        if check:
            print("OUT OF DATE: " + path.name)
        else:
            _write(path, text)
            print("rewritten  : " + path.name)
    if check and differences:
        sys.exit(1)


if __name__ == "__main__":
    main()
