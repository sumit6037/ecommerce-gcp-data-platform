"""Read-only ADC, GCS and Firestore probes; no fixtures, leases or jobs created."""
from __future__ import annotations

import time

from .acceptance import private_diagnostic


def cloud_probes(suite):
    context = {}

    def adc():
        import google.auth
        from google.auth.transport.requests import Request
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        transport = Request()
        def bounded_request(*args, **kwargs):
            kwargs["timeout"] = 20
            return transport(*args, **kwargs)
        credentials.refresh(bounded_request)
        context["credentials"] = credentials
        return {"credential_module": type(credentials).__module__,
                "quota_project": getattr(credentials, "quota_project_id", None)}

    def gcs():
        from google.cloud import storage
        client = storage.Client(project=suite.project, credentials=context["credentials"])
        exists = client.bucket(suite.project + "-commerce-source").blob("catalog.json").exists(timeout=20, retry=None)
        if not exists:
            raise FileNotFoundError("Source catalog is missing")
        return {"source_catalog_exists": True}

    def firestore():
        from google.cloud import firestore
        client = firestore.Client(project=suite.project, credentials=context["credentials"])
        snapshot = client.collection("coordination").document("acceptance-chaos").get(timeout=20, retry=None)
        lease = snapshot.to_dict() or {}
        return {"default_database_readable": True, "acceptance_lease_active": lease.get("expires", 0) > time.time()}

    return {"adc": adc, "gcs": gcs, "firestore": firestore}


def diagnose(suite, probes=None):
    results = []
    for name, probe in (cloud_probes(suite) if probes is None else probes).items():
        if name != "adc" and any(r["name"] == "adc" and r["status"] == "ERROR" for r in results):
            results.append({"name": name, "status": "SKIPPED", "reason": "ADC refresh failed"})
            continue
        try:
            results.append({"name": name, "status": "OK", "observations": probe()})
        except Exception as exc:
            results.append({"name": name, "status": "ERROR", "exception_type": type(exc).__name__,
                            "private_diagnostics": private_diagnostic(suite.private, "diagnostic-" + name, exc)})
    return {"kind": "read-only-cloud-diagnostics", "project": suite.project, "checks": results}
