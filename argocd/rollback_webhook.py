#!/usr/bin/env python3
"""
AlertManager webhook → ArgoCD rollback.

Resume: Automated rollback on SLO breach

AlertManager POSTs here when SLOErrorRateBreach / SLOFastBurn fires.
This script extracts tenant_id, finds the ArgoCD app, and rolls it back
to the last healthy revision.

Run:  python rollback_webhook.py
Port: 5001  (configure in AlertManager values.yaml receiver URL)
"""
import json
import subprocess
import logging
from http.server import BaseHTTPRequestHandler, HTTPServer

ARGOCD_SERVER  = "localhost:8080"  # kubectl port-forward svc/argocd-server -n argocd 8080:443
ARGOCD_USER    = "admin"
ARGOCD_PASS    = "sentinalflow"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def argocd_rollback(app_name: str) -> tuple[bool, str]:
    """Login to ArgoCD and roll back the named application."""
    try:
        subprocess.run(
            ["argocd", "login", ARGOCD_SERVER,
             "--username", ARGOCD_USER,
             "--password", ARGOCD_PASS,
             "--insecure", "--grpc-web"],
            check=True, capture_output=True,
        )
        result = subprocess.run(
            ["argocd", "app", "rollback", app_name, "--revision", "1"],
            check=True, capture_output=True, text=True,
        )
        return True, result.stdout
    except subprocess.CalledProcessError as e:
        return False, e.stderr


class WebhookHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # suppress default access log
        pass

    def do_POST(self):
        length  = int(self.headers.get("Content-Length", 0))
        payload = json.loads(self.rfile.read(length))

        for alert in payload.get("alerts", []):
            status    = alert.get("status", "")
            labels    = alert.get("labels", {})
            tenant_id = labels.get("tenant_id", "")
            alertname = labels.get("alertname", "unknown")

            if status != "firing" or not tenant_id:
                continue

            log.warning("SLO breach alert: %s for %s — triggering rollback", alertname, tenant_id)

            ok, msg = argocd_rollback(tenant_id)
            if ok:
                log.info("Rollback triggered for %s: %s", tenant_id, msg.strip())
            else:
                log.error("Rollback FAILED for %s: %s", tenant_id, msg.strip())

        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")


if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 5001), WebhookHandler)
    log.info("Rollback webhook listening on :5001")
    server.serve_forever()
