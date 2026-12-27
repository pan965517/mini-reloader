import hashlib
import html
import os
import socket
from datetime import datetime, timezone

from flask import Flask, jsonify

app = Flask(__name__)

NORMAL_VOLUME_FILE = "/etc/config/banner.txt"
SUBPATH_VOLUME_FILE = "/etc/subpath/mode.txt"


def read_file_safe(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except OSError as exc:
        return f"<read error: {exc}>"


def mask_secret(value: str) -> str:
    """遮罩 Secret 內容，僅保留長度、末 4 碼與雜湊指紋方便 Demo 比對。"""
    if not value:
        return "<unset>"
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:8]
    tail = value[-4:] if len(value) > 4 else "****"
    return f"****{tail} (len={len(value)}, sha256={digest})"


def collect_state() -> dict:
    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "pod_name": os.environ.get("POD_NAME") or socket.gethostname(),
        "pod_namespace": os.environ.get("POD_NAMESPACE", "unknown"),
        "env_from_configmap": {
            "APP_MESSAGE": os.environ.get("APP_MESSAGE", "<unset>"),
            "APP_THEME": os.environ.get("APP_THEME", "<unset>"),
        },
        "env_from_secret": {
            "API_KEY_MASKED": mask_secret(os.environ.get("API_KEY", "")),
        },
        "volume_mounts": {
            "normal_volume_banner": read_file_safe(NORMAL_VOLUME_FILE),
            "subpath_volume_mode": read_file_safe(SUBPATH_VOLUME_FILE),
        },
    }


@app.route("/healthz")
def healthz():
    return jsonify({"status": "ok"}), 200


@app.route("/api/info")
def api_info():
    return jsonify(collect_state()), 200


@app.route("/")
def index():
    s = collect_state()
    theme = s["env_from_configmap"]["APP_THEME"].lower()
    accent = "#0f766e" if theme == "forest" else "#1d4ed8" if theme == "ocean" else "#6d28d9"

    def esc(val: str) -> str:
        return html.escape(str(val))

    return f"""<!DOCTYPE html>
<html lang="zh-Hant">
<head>
  <meta charset="utf-8" />
  <title>Mini Reloader Demo App</title>
  <style>
    body {{ font-family: system-ui, sans-serif; background: #f8fafc; margin: 2rem; color: #0f172a; }}
    .card {{ max-width: 720px; margin: auto; background: #fff; border-top: 6px solid {accent};
             border-radius: 10px; padding: 1.5rem 2rem; box-shadow: 0 2px 10px rgba(0,0,0,.08); }}
    table {{ width: 100%; border-collapse: collapse; margin-top: 1rem; }}
    th, td {{ text-align: left; padding: .6rem .8rem; border-bottom: 1px solid #e2e8f0; }}
    th {{ width: 38%; color: #475569; }}
    code {{ background: #f1f5f9; padding: .15rem .4rem; border-radius: 4px; }}
  </style>
</head>
<body>
  <div class="card">
    <h2>Mini Reloader Demo App</h2>
    <p>Time (UTC): <code>{esc(s["timestamp_utc"])}</code> | Pod: <code>{esc(s["pod_name"])}</code></p>
    <table>
      <tr><th>envFrom ConfigMap (APP_MESSAGE)</th><td><code>{esc(s["env_from_configmap"]["APP_MESSAGE"])}</code></td></tr>
      <tr><th>envFrom ConfigMap (APP_THEME)</th><td><code>{esc(s["env_from_configmap"]["APP_THEME"])}</code></td></tr>
      <tr><th>envFrom Secret (API_KEY)</th><td><code>{esc(s["env_from_secret"]["API_KEY_MASKED"])}</code></td></tr>
      <tr><th>一般 Volume (/etc/config/banner.txt)</th><td><code>{esc(s["volume_mounts"]["normal_volume_banner"])}</code></td></tr>
      <tr><th>subPath Volume (/etc/subpath/mode.txt)</th><td><code>{esc(s["volume_mounts"]["subpath_volume_mode"])}</code></td></tr>
    </table>
    <p style="margin-top:1rem;font-size:.9rem;color:#64748b;">
      JSON 端點：<code>/api/info</code>｜健康檢查：<code>/healthz</code>
    </p>
  </div>
</body>
</html>"""


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, threaded=True)
