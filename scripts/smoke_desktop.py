"""用本机 Codex 运行时、回环配对和模拟模型验证桌面消息转接。"""
import json
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class MockModel(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if not self.path.endswith("/responses"):
            self.send_error(404)
            return
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(b'event: response.created\ndata: {"type":"response.created","response":{"id":"resp_test"}}\n\n')
        self.wfile.flush()
        self.server.seen.put(True)
        self.server.finished.wait(90)


class Client:
    def __init__(self, stack, cmd, env, cwd):
        self.proc = subprocess.Popen(cmd, env=env, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        stack.callback(self.close)
        self.inbox = queue.Queue()
        threading.Thread(target=self.read, daemon=True).start()
        self.seq = 0

    def read(self):
        for line in self.proc.stdout:
            msg = json.loads(line)
            if "id" in msg:
                self.inbox.put(msg)
        self.inbox.put(None)

    def close(self):
        self.proc.stdin.close()
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            self.proc.wait(timeout=5)

    def call(self, method, params):
        self.seq += 1
        self.proc.stdin.write(json.dumps(dict(id=self.seq, method=method, params=params)).encode() + b"\n")
        self.proc.stdin.flush()
        r = self.inbox.get(timeout=22)
        if not r or "error" in r or r.get("id") != self.seq:
            raise RuntimeError((method, r))
        if method == "initialize":
            self.proc.stdin.write(b'{"method":"initialized","params":{}}\n')
            self.proc.stdin.flush()
        return r["result"]

    def tool(self, thread, name, **args):
        r = self.call("tools/call", {"name": name, "arguments": args, "_meta": {"threadId": thread}})
        text = r["content"][0]["text"]
        if r.get("isError"):
            raise RuntimeError(text)
        return json.loads(text)


def main():
    binary, cli = [Path(p).resolve(strict=True) for p in sys.argv[1:3]]
    with tempfile.TemporaryDirectory(prefix=".mvp-", dir=Path.home()) as folder, ExitStack() as stack:
        root = Path(folder)
        bridge = root / ("mvp-codex-desktop" + binary.suffix)
        shutil.copy2(binary, bridge)
        http = ThreadingHTTPServer(("127.0.0.1", 0), MockModel)
        http.seen = queue.Queue()
        http.finished = threading.Event()
        threading.Thread(target=http.serve_forever, daemon=True).start()
        stack.callback(http.server_close)
        stack.callback(http.shutdown)
        stack.callback(http.finished.set)
        home = root / "codex"
        home.mkdir()
        (home / "config.toml").write_text(
            'model = "gpt-5.4"\nmodel_provider = "localmock"\n'
            '[features]\nplugins = false\nremote_plugin = false\n[model_providers.localmock]\n'
            f'name = "Mock"\nbase_url = "http://127.0.0.1:{http.server_port}/v1"\nwire_api = "responses"\n'
            f"[projects.'{root}']\ntrust_level = \"trusted\"\n", encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CODEX_", "MVP_AGENT_", "OPENAI_"))}
        env.update(RUST_LOG="error", GIT_ALLOW_PROTOCOL="file", CODEX_HOME=str(home),
                   MVP_AGENT_DESKTOP_CLI=str(cli), MVP_AGENT_CODEX=str(cli))
        ui = Client(stack, [bridge, "-c", "features.code_mode_host=true", "app-server", "--analytics-default-enabled"], env, root)
        ui.call("initialize", {"clientInfo": {"name": "desktop_smoke", "version": "1"}, "capabilities": {"experimentalApi": True}})
        dispatcher = ui.call("thread/start", {"cwd": folder, "permissions": ":danger-full-access", "approvalPolicy": "never"})["thread"]["id"]
        turn = ui.call("turn/start", {"threadId": dispatcher, "input": [{"type": "text", "text": "mock dispatcher"}]})["turn"]["id"]
        http.seen.get(timeout=12)

        def service(e, action):
            return subprocess.check_output([binary, "service", action], env=e, cwd=root, timeout=25,
                                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

        def mcp(e):
            stack.callback(service, e, "stop")
            client = Client(stack, [binary, "mcp"], e, root)
            client.call("initialize", {"protocolVersion": "2025-11-25"})
            return client

        hostenv = dict(env, MVP_AGENT_HOME=str(root / "host"), MVP_AGENT_INHERIT_PERMISSIONS_FROM=dispatcher,
                       MVP_AGENT_CODEX_SOCKET=str(home / "mvp-desktop/owner.sock"))
        host = mcp(hostenv)
        # The origin uses a private runtime so reports must reach the native queue.
        originenv = dict(env, MVP_AGENT_HOME=str(root / "origin"), MVP_AGENT_CODEX_SOCKET=str(home / "unused.sock"))
        # A CLI that exits on 'app-server' simulates a broken local installation.
        origin = mcp(dict(originenv, MVP_AGENT_CODEX=str(binary)))
        code = host.tool(dispatcher, "host", workspace=folder, listen="127.0.0.1:0", dispatchMode="worker_required")["code"]
        state = json.loads(service(hostenv, "status"))
        assert state["dispatcherRuntime"] == "active" and state["workerPermissions"] == "inherit", state
        print("PASS service: active, inherit")
        caller = ui.call("thread/start", {"cwd": folder})["thread"]["id"]
        caller_turn = ui.call("turn/start", {"threadId": caller, "input": [{"type": "text", "text": "mock origin"}]})["turn"]["id"]
        http.seen.get(timeout=12)
        origin.tool(caller, "pair", code=code)
        task = None
        for rev, text in enumerate(("first-message-123", "additional-message-456")):
            fields = {"taskId": task} if task else {}
            task = origin.tool(caller, "send", text=text, requestId=str(uuid.uuid4()), **fields)["taskId"]
            for _ in range(80):
                info = origin.tool(caller, "status", taskId=task, inspectQueue=True)
                receipts = info.get("hostQueue", {}).get("recentDeliveries", [])
                if len(receipts) == rev + 1 and receipts[-1]["stage"] == "applied":
                    break
                time.sleep(0.15)
            else:
                raise RuntimeError(receipts)
            for _ in range(50):
                data = ui.call("thread/turns/list", {"threadId": dispatcher, "limit": 1, "itemsView": "full", "sortDirection": "desc"})["data"][0]
                items = [v for v in data["items"] if v["type"] == "userMessage"]
                if data["id"] == turn and json.dumps(items).count(text) == 1:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("input missing or repeated in original turn")
            assert json.dumps(items, ensure_ascii=False).count("提交负责人：") == rev + 1
            print(f"PASS revision {rev}: applied to same turn exactly once with commit instructions")
        worker = host.tool(dispatcher, "work", taskId=task, originRevision=1)["workerThreadId"]
        http.seen.get(timeout=12)
        repeat = host.tool(dispatcher, "work", taskId=task, originRevision=1)
        assert worker != dispatcher and repeat["workerThreadId"] == worker and repeat["reused"]
        path = Path(ui.call("thread/read", {"threadId": worker})["thread"]["path"])
        assert path.is_relative_to(home)
        for _ in range(50):
            contexts = [json.loads(line)["payload"] for line in path.read_bytes().splitlines() if b'"type":"turn_context"' in line[:100]]
            if contexts:
                break
            time.sleep(0.1)
        c = contexts[-1]
        assert c["sandbox_policy"]["type"] == "danger-full-access" and c["approval_policy"] == "never"
        print("PASS worker: independent, reused, danger-full-access / never")
        result = host.tool(dispatcher, "send", taskId=task, to="worker", requestId=str(uuid.uuid4()), text="worker-update")
        assert result["deliveryStatus"] == "applied", result
        for _ in range(50):
            data = ui.call("thread/turns/list", {"threadId": worker, "limit": 1, "itemsView": "full", "sortDirection": "desc"})["data"][0]
            inputs = [v for v in data["items"] if v["type"] == "userMessage"]
            if json.dumps(inputs, ensure_ascii=False).count("提交负责人：") == 2:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("missing or repeated commit instructions on worker dispatch or steer")
        print("PASS worker dispatch and steer with commit instructions")
        ui.call("turn/interrupt", {"threadId": dispatcher, "turnId": turn})
        for _ in range(35):
            state = json.loads(service(hostenv, "status"))
            if state["dispatcherRuntime"] == "idle":
                break
            time.sleep(0.1)
        assert state["dispatcherRuntime"] == "idle", state
        print("PASS original dispatcher returned to idle")
        progress = host.tool(dispatcher, "send", taskId=task, text="compiling", state="running",
                             requestId=str(uuid.uuid4()), reportKind="progress", mode="status_only")
        assert progress["deliveryStatus"] == "recorded", progress
        report = dict(taskId=task, text="result ready", state="done", originRevision=1,
                      requestId=str(uuid.uuid4()), mode="status_only")
        sent = host.tool(dispatcher, "send", **report)
        assert sent["mode"] == "steer", sent
        for _ in range(80):
            receipts = host.tool(dispatcher, "status", taskId=task)["reportDeliveries"]
            if len(receipts) == 1 and receipts[0]["stage"] == "delayed":
                break
            time.sleep(0.15)
        else:
            raise RuntimeError((sent, receipts, service(originenv, "status")))
        runtime = json.loads(service(originenv, "status"))["codexRuntime"]
        assert runtime["state"] == "initialize_failed" and Path(runtime["codexPath"]).samefile(binary), runtime
        print("PASS failed origin handshake reported as delayed, not admitted")
        if "--wait-alert" in sys.argv[3:]:
            # The interrupt above can pause this task. Wait for earlier steer
            # events to settle before explicitly resuming this test dispatcher.
            for _ in range(50):
                info = host.tool(dispatcher, "status", taskId=task, inspectQueue=True)
                if not info["localQueue"].get("dispatcher"):
                    break
                time.sleep(0.2)
            print("dispatcher after interrupt", info.get("notificationsPaused", False), info["localQueue"].get("dispatcher"))
            if info.get("notificationsPaused"):
                host.tool(dispatcher, "status", taskId=task, resume=True)
            for _ in range(75):
                receipt = host.tool(dispatcher, "status", taskId=task)["reportDeliveries"][0]
                if receipt.get("alertedAt"):
                    queue_items = ui.call("thread/queue/list", {"threadId": dispatcher})["data"]
                    turns = ui.call("thread/turns/list", {"threadId": dispatcher, "limit": 2, "itemsView": "full", "sortDirection": "desc"})["data"]
                    if "回报投递告警" in json.dumps([queue_items, turns], ensure_ascii=False):
                        break
                time.sleep(1)
            else:
                info = host.tool(dispatcher, "status", taskId=task, inspectQueue=True)
                raise RuntimeError(("missing dispatcher warning", receipt, info["localQueue"], info.get("notificationsPaused"), service(hostenv, "status")))
            print("PASS prolonged disconnect surfaced in dispatcher Codex")
        service(originenv, "stop")
        origin = mcp(originenv)
        origin.tool(caller, "hosts")
        for _ in range(80):
            receipts = host.tool(dispatcher, "status", taskId=task)["reportDeliveries"]
            if len(receipts) == 1 and receipts[0]["stage"] == "admitted":
                break
            time.sleep(0.15)
        else:
            raise RuntimeError((sent, receipts, service(originenv, "status")))
        replay = host.tool(dispatcher, "send", **report)
        assert replay["deliveryStatus"] == "admitted" and replay["reportDelivery"] == receipts[0], replay
        assert replay["reportDelivery"]["eventId"] == sent["reportDelivery"]["eventId"]
        assert json.loads(service(originenv, "status"))["codexRuntime"]["state"] == "connected"
        queued = ui.call("thread/queue/list", {"threadId": caller})["data"]
        assert len(queued) == 1 and "result ready" in json.dumps(queued), queued
        print("PASS silent progress and exactly one admitted completion visible to the origin")
        ui.call("turn/interrupt", {"threadId": caller, "turnId": caller_turn})


if __name__ == "__main__":
    main()
