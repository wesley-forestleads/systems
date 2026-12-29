"""Deterministic Kestra CLI helper for validating, deploying, reverting, and executing flows on lip5i.

Reads credentials directly from ~/.kestractl/config.yaml without printing or logging secrets.
"""
from __future__ import annotations

import argparse
import base64
import json
import pathlib
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def load_kestra_config() -> tuple[str, dict[str, str]]:
    cfg_path = pathlib.Path.home() / ".kestractl" / "config.yaml"
    txt = cfg_path.read_text(encoding="utf-8")

    def grab(key: str) -> str:
        m = re.search(rf"^\s*{key}:\s*(.+)$", txt, flags=re.MULTILINE)
        if not m:
            raise RuntimeError(f"Missing {key} in {cfg_path}")
        return m.group(1).strip().strip("\"'")

    host = grab("host").rstrip("/")
    user = grab("username")
    pw = grab("password")
    token = base64.b64encode(f"{user}:{pw}".encode("utf-8")).decode("ascii")
    return host, {"Authorization": f"Basic {token}"}


def parse_flow_identity(yaml_text: str, path_hint: str = "") -> tuple[str, str]:
    m_id = re.search(r"^id:\s*([^\s#]+)", yaml_text, flags=re.MULTILINE)
    m_ns = re.search(r"^namespace:\s*([^\s#]+)", yaml_text, flags=re.MULTILINE)
    if not m_id or not m_ns:
        raise ValueError(f"Could not parse id/namespace from {path_hint}")
    return m_ns.group(1).strip("\"'"), m_id.group(1).strip("\"'")


def http_request(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
    timeout: int = 30,
) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=body, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def validate_flow(yaml_path: pathlib.Path) -> tuple[bool, str]:
    host, auth = load_kestra_config()
    raw = yaml_path.read_text(encoding="utf-8").replace("\r\n", "\n")
    ns, fid = parse_flow_identity(raw, str(yaml_path))
    hdrs = dict(auth)
    hdrs["Content-Type"] = "application/x-yaml"
    code, resp_bytes = http_request(f"{host}/api/v1/main/flows/validate", "POST", hdrs, raw.encode("utf-8"))
    if code != 200:
        return False, f"{ns}/{fid}: HTTP {code} from validate: {resp_bytes.decode('utf-8', 'replace')[:400]}"
    payload = json.loads(resp_bytes.decode("utf-8"))
    items = payload if isinstance(payload, list) else [payload]
    errors = []
    for item in items:
        if item.get("constraints"):
            errors.append(str(item["constraints"]))
        if item.get("outdated") and item.get("deprecationPaths"):
            # Deprecation warnings are non-fatal unless constraints fail
            pass
    if errors:
        return False, f"{ns}/{fid}: VALIDATION FAILED: {'; '.join(errors)}"
    return True, f"{ns}/{fid}: valid"


def deploy_flow(yaml_path: pathlib.Path) -> dict:
    ok, msg = validate_flow(yaml_path)
    if not ok:
        raise RuntimeError(msg)
    host, auth = load_kestra_config()
    raw = yaml_path.read_text(encoding="utf-8").replace("\r\n", "\n")
    ns, fid = parse_flow_identity(raw, str(yaml_path))

    get_code, _ = http_request(f"{host}/api/v1/main/flows/{ns}/{fid}", "GET", auth)
    hdrs = dict(auth)
    hdrs["Content-Type"] = "application/x-yaml"
    if get_code == 200:
        code, body = http_request(f"{host}/api/v1/main/flows/{ns}/{fid}", "PUT", hdrs, raw.encode("utf-8"))
    elif get_code == 404:
        code, body = http_request(f"{host}/api/v1/main/flows", "POST", hdrs, raw.encode("utf-8"))
    else:
        raise RuntimeError(f"Unexpected GET status {get_code} checking {ns}/{fid}")

    if code not in (200, 201):
        raise RuntimeError(f"Deploy failed for {ns}/{fid} (HTTP {code}): {body.decode('utf-8', 'replace')[:500]}")
    res = json.loads(body.decode("utf-8"))
    print(f"DEPLOYED {ns}/{fid} -> rev {res.get('revision')}")
    return res


def upload_ns_file(namespace: str, rel_path: str, local_path: pathlib.Path) -> None:
    host, auth = load_kestra_config()
    rel_clean = rel_path.lstrip("/").replace("\\", "/")
    content = local_path.read_text(encoding="utf-8").replace("\r\n", "\n").encode("utf-8")

    boundary = f"----KestraDeploy{uuid.uuid4().hex}"
    parts = [
        f"--{boundary}\r\n".encode("utf-8"),
        f'Content-Disposition: form-data; name="fileContent"; filename="{pathlib.Path(rel_clean).name}"\r\n'.encode("utf-8"),
        b"Content-Type: application/octet-stream\r\n\r\n",
        content,
        f"\r\n--{boundary}--\r\n".encode("utf-8"),
    ]
    body = b"".join(parts)
    hdrs = dict(auth)
    hdrs["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    q_path = urllib.parse.quote("/" + rel_clean, safe="/")
    url = f"{host}/api/v1/main/namespaces/{namespace}/files?path={q_path}"
    code, resp = http_request(url, "POST", hdrs, body)
    if code not in (200, 201, 204):
        raise RuntimeError(f"Namespace file upload failed ({code}): {resp.decode('utf-8', 'replace')[:400]}")

    # Read back via API to verify byte-for-byte match
    get_code, read_back = http_request(url, "GET", auth)
    if get_code != 200 or read_back.replace(b"\r\n", b"\n") != content:
        raise RuntimeError(f"Namespace file read-back mismatch on {namespace}:{rel_clean} (HTTP {get_code})")
    print(f"UPLOADED & VERIFIED namespace file {namespace}:/{rel_clean} ({len(content)} bytes)")


def run_flow(
    namespace: str,
    flow_id: str,
    inputs: dict[str, object] | None = None,
    wait: bool = True,
    timeout_s: int = 240,
) -> dict:
    host, auth = load_kestra_config()
    inputs = inputs or {}
    boundary = f"----KestraExec{uuid.uuid4().hex}"
    chunks: list[bytes] = []
    for k, v in inputs.items():
        val_str = ("true" if v else "false") if isinstance(v, bool) else str(v)
        chunks.append(f"--{boundary}\r\n".encode("utf-8"))
        chunks.append(f'Content-Disposition: form-data; name="{k}"\r\n\r\n'.encode("utf-8"))
        chunks.append(val_str.encode("utf-8") + b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode("utf-8"))
    body = b"".join(chunks) if inputs else b""
    hdrs = dict(auth)
    if inputs:
        hdrs["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    url = f"{host}/api/v1/main/executions/{namespace}/{flow_id}"
    code, resp = http_request(url, "POST", hdrs, body if inputs else b"")
    if code not in (200, 201):
        raise RuntimeError(f"Failed triggering {namespace}/{flow_id} (HTTP {code}): {resp.decode('utf-8', 'replace')[:400]}")
    exec_obj = json.loads(resp.decode("utf-8"))
    exec_id = exec_obj["id"]
    if not wait:
        return {"id": exec_id, "state": exec_obj.get("state", {}).get("current"), "outputs": {}, "logs": []}

    deadline = time.monotonic() + timeout_s
    terminal = {"SUCCESS", "WARNING", "FAILED", "KILLED", "CANCELLED"}
    state = "CREATED"
    while time.monotonic() < deadline:
        c2, b2 = http_request(f"{host}/api/v1/main/executions/{exec_id}", "GET", auth)
        if c2 == 200:
            exec_obj = json.loads(b2.decode("utf-8"))
            state = exec_obj.get("state", {}).get("current", "")
            if state in terminal:
                break
        time.sleep(1.0)
    else:
        raise TimeoutError(f"Execution {exec_id} ({namespace}/{flow_id}) timed out after {timeout_s}s (last state={state})")

    c_log, b_log = http_request(f"{host}/api/v1/main/logs/{exec_id}", "GET", auth)
    logs = json.loads(b_log.decode("utf-8")) if c_log == 200 else []
    return {
        "id": exec_id,
        "state": state,
        "outputs": exec_obj.get("outputs") or {},
        "taskRunList": exec_obj.get("taskRunList") or [],
        "logs": logs,
    }


def collect_all_flow_files(root: pathlib.Path) -> list[pathlib.Path]:
    files = []
    for folder in ("flows", "system-flows"):
        d = root / folder
        if d.exists():
            files.extend(sorted(d.rglob("*.yml")))
    return files


def main() -> int:
    ap = argparse.ArgumentParser(description="Validate, deploy, or revert Kestra flows on lip5i.")
    ap.add_argument("--validate-all", action="store_true")
    ap.add_argument("--validate", nargs="+")
    ap.add_argument("--deploy", nargs="+")
    ap.add_argument("--upload-ns-file", nargs=3, metavar=("NAMESPACE", "REL_PATH", "LOCAL_PATH"))
    ap.add_argument("--revert-baseline", nargs="+", help="Revert given repo-relative path(s) to baseline-live-2026-12-29 and deploy")
    args = ap.parse_args()

    if args.validate_all:
        files = collect_all_flow_files(REPO_ROOT)
        bad = 0
        for f in files:
            ok, msg = validate_flow(f)
            if not ok:
                print("FAIL:", msg, file=sys.stderr)
                bad += 1
        print(f"Validated {len(files)} flows ({len(files) - bad} valid, {bad} failed).")
        return 1 if bad else 0

    if args.validate:
        bad = 0
        for p in args.validate:
            ok, msg = validate_flow(pathlib.Path(p))
            print(msg)
            if not ok:
                bad += 1
        return 1 if bad else 0

    if args.deploy:
        for p in args.deploy:
            deploy_flow(pathlib.Path(p))
        return 0

    if args.upload_ns_file:
        ns, rel, loc = args.upload_ns_file
        upload_ns_file(ns, rel, pathlib.Path(loc))
        return 0

    if args.revert_baseline:
        for rel in args.revert_baseline:
            subprocess.run(["git", "-C", str(REPO_ROOT), "checkout", "baseline-live-2026-12-29", "--", rel], check=True)
            target = REPO_ROOT / rel
            if rel.startswith(("flows/", "system-flows/")):
                deploy_flow(target)
            elif rel.startswith("scripts/plain_fetch"):
                upload_ns_file("forestleads.leadgen", rel, target)
        return 0

    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
