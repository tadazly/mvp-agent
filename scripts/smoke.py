"""Exercise the packaged stdio server using an isolated data directory."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    binary = Path(sys.argv[1]).resolve(strict=True)
    plugin = Path(__file__).resolve().parents[1] / "plugins" / "mvp-agent"
    manifest = json.loads((plugin / ".codex-plugin" / "plugin.json").read_text(encoding="utf-8"))
    messages = [
        {"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        {"id": 2, "method": "tools/list"},
    ]
    wire = "".join(json.dumps({"jsonrpc": "2.0", **m}) + "\n" for m in messages)
    with tempfile.TemporaryDirectory() as data:
        result = subprocess.run(
            [str(binary), "mcp"], input=wire, capture_output=True, text=True,
            encoding="utf-8", timeout=20, check=True, cwd=data,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            env={**os.environ, "MVP_AGENT_HOME": data},
        )
    init, listed = [json.loads(line)["result"] for line in result.stdout.splitlines()]
    assert init["serverInfo"]["version"] == manifest["version"]
    assert {t["name"] for t in listed["tools"]} == {"host", "hosts", "pair", "send", "status", "history", "work", "watch"}


if __name__ == "__main__":
    main()
