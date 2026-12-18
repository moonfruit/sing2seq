#!/usr/bin/env python3
"""Update only the two installed Seq dashboards, optionally for a single instance."""

import argparse
import json
import re
import subprocess
import tempfile
from pathlib import Path


def render(template, ids, signals, instance_signal):
    # Resolve only the shared signal references used by our dashboard templates.
    def reference(match):
        name = match[1]
        signal = json.loads((template.parent / name).read_text(encoding="utf-8"))
        signal_id = ids.get(name)
        if signals.get(signal_id, {}).get("Title") != signal["Title"]:
            raise SystemExit(f"Check the server and import state for {name}")
        return json.dumps(signal_id)

    text = template.read_text(encoding="utf-8")
    dashboard = json.loads(
        re.sub(r'ref\("(signal-[\w-]+\.template)"\)', reference, text)
    )
    if instance_signal:
        dashboard["SignalExpression"] = {"Kind": "Signal", "SignalId": instance_signal}
        for chart in dashboard["Charts"]:
            for query in chart["Queries"]:
                query["GroupBy"].remove("Instance")
                if not query["GroupBy"] and len(query["Measurements"]) == 1:
                    query["DisplayStyle"]["SuppressLegend"] = True
    return dashboard


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state", type=Path, default=Path.home() / "sing2seq-dashboard.state"
    )
    parser.add_argument("--profile", help="seqcli connection profile")
    parser.add_argument(
        "--instance", help="instance with a shared equality signal, e.g. macbook"
    )
    args = parser.parse_args()
    connection = ["--profile", args.profile] if args.profile else []
    ids = json.loads(args.state.read_text(encoding="utf-8"))["created"]
    templates = Path(__file__).resolve().parent / "seq"

    def entities(kind):
        rows = subprocess.check_output(
            ["seqcli", kind, "list", "--json", *connection], text=True
        )
        return {obj["Id"]: obj for obj in map(json.loads, rows.splitlines())}

    dashboards = entities("dashboard")
    signals = entities("signal")
    selected = None
    if args.instance is not None:
        value = args.instance.replace("'", "''")
        matches = [
            s["Id"]
            for s in signals.values()
            if [f["Filter"] for f in s["Filters"]] == [f"Instance = '{value}'"]
        ]
        if len(matches) != 1:
            parser.error(
                f"Expected one shared signal for instance {args.instance!r}, found {len(matches)}"
            )
        selected = matches[0]

    with tempfile.TemporaryDirectory() as folder:
        for path in templates.glob("dashboard-*.template"):
            dashboard = render(path, ids, signals, selected)
            if (
                dashboards.get(ids.get(path.name), {}).get("Title")
                != dashboard["Title"]
            ):
                parser.error(f"Check the server and import state for {path.name}")
            (Path(folder) / path.name).write_text(
                json.dumps(dashboard, ensure_ascii=False), encoding="utf-8"
            )
        subprocess.run(
            [
                "seqcli",
                "template",
                "import",
                "-i",
                folder,
                "--state",
                args.state,
                *connection,
            ],
            check=True,
        )


if __name__ == "__main__":
    main()
