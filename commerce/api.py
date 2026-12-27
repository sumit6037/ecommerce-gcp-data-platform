"""HTTP entry point for orders-api, status-api and IAM-protected pii-lookup."""
from __future__ import annotations

import base64
import hmac
import json
import logging
import os
import random
import time
import urllib.parse
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .coordination import Busy, Coordinator
from .core import canonical, configure_logging, digest, iso, latest, timestamp
from .secrets import secret
from .storage import committed, publish, read_json, store


def signed(value):
    data = base64.urlsafe_b64encode(canonical(value)).decode().rstrip("=")
    signature = hmac.digest(secret("API_TOKEN").encode(), data.encode(), "sha256").hex()
    return data + "." + signature


def unsigned(value):
    data, signature = value.split(".", 1)
    expected = hmac.digest(secret("API_TOKEN").encode(), data.encode(), "sha256").hex()
    if not hmac.compare_digest(signature, expected):
        raise ValueError("invalid page token")
    return json.loads(base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)))


def snapshot(start, end, size, request_id):
    source = store("source")
    identity = digest(canonical([start, end, size, request_id]))
    prefix = "snapshots/" + identity
    existing = committed(source, prefix, verify_objects=False)
    if existing:
        return identity, existing
    with Coordinator().lease("snapshot-" + identity, ttl=1800):
        existing = committed(source, prefix, verify_objects=False)
        if existing:
            return identity, existing
        cursor, stop, rows = timestamp(start).replace(minute=0, second=0, microsecond=0), timestamp(end), []
        while cursor < stop:
            for marker in source.list(f"orders/hour={iso(cursor)[:13]}/"):
                if not marker.endswith("/_SUCCESS"):
                    continue
                batch = committed(source, marker.rsplit("/", 1)[0])
                for obj in batch["objects"]:
                    rows.extend(row for row in read_json(source, obj["key"])
                                if timestamp(start) <= timestamp(row["updated_at"]) < stop)
            cursor += timedelta(hours=1)
        rows = sorted(latest(rows, ("order_id",)), key=lambda r: (r["updated_at"], r["order_id"]))
        objects = []
        for offset in range(0, max(1, len(rows)), size):
            data = canonical(rows[offset:offset + size])
            key = f"{prefix}/page-{offset // size:06d}.json"
            source.put(key, data)
            objects.append({"key": key, "sha256": digest(data), "rows": len(rows[offset:offset + size])})
        if source.exists(prefix + "/manifest.json"):
            source.delete(prefix + "/manifest.json")
        result = publish(source, prefix, objects, {"start": start, "end": end, "size": size})
        return identity, result


class Handler(BaseHTTPRequestHandler):
    server_version = "Commerce/1"

    def log_message(self, format, *args):
        # Do not log URLs or customer IDs from support requests.
        logging.info("http method=%s status=%s", self.command, args[1] if len(args) > 1 else "",
                     extra={"run_id": self.headers.get("X-Request-Id", "")})

    def respond(self, status, value, headers=None):
        payload = canonical(value)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        for key, val in (headers or {}).items():
            self.send_header(key, str(val))
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        try:
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path == "/health":
                return self.respond(200, {"status": "healthy", "service": os.environ.get("SERVICE", "orders-api")})
            service = os.environ.get("SERVICE", "orders-api")
            if service == "orders-api" and parsed.path == "/v1/orders":
                return self.orders(dict(urllib.parse.parse_qsl(parsed.query)))
            if service == "status-api":
                return self.status(parsed.path)
            if service == "pii-lookup" and parsed.path.startswith("/v1/customers/"):
                return self.lookup(urllib.parse.unquote(parsed.path.rsplit("/", 1)[1]))
            self.respond(404, {"error": "not found"})
        except Busy:
            self.respond(503, {"error": "snapshot busy"}, {"Retry-After": "2"})
        except (ValueError, KeyError) as exc:
            self.respond(400, {"error": str(exc)})
        except PermissionError:
            self.respond(403, {"error": "permission denied"})
        except FileNotFoundError:
            self.respond(404, {"error": "resource not found"})
        except Exception:
            logging.exception("request failed")
            self.respond(500, {"error": "internal error"})

    def orders(self, query):
        supplied = self.headers.get("Authorization", "")
        if not hmac.compare_digest(supplied, "Bearer " + secret("API_TOKEN")):
            return self.respond(401, {"error": "invalid bearer token"})
        if not Coordinator().permit("orders-api", 5):
            return self.respond(429, {"error": "rate limited"}, {"Retry-After": "1"})
        config = {"rate_429": float(os.getenv("CHAOS_429", ".10")),
                  "rate_5xx": float(os.getenv("CHAOS_5XX", ".03")),
                  "rate_slow": float(os.getenv("CHAOS_SLOW", ".005")),
                  "duplicates": os.getenv("CHAOS_DUPLICATES", "true") == "true",
                  "seed": int(os.getenv("CHAOS_SEED", "42"))}
        source = store("source")
        if source.exists("control/chaos.json"):
            config.update(read_json(source, "control/chaos.json"))
        # Seed + request identity + per-process sequence makes call sequences reproducible.
        self.server.sequence += 1
        sample = random.Random(f"{config['seed']}:{self.server.sequence}:{self.headers.get('X-Request-Id', '')}").random()
        if sample < config["rate_429"]:
            return self.respond(429, {"error": "injected 429"}, {"Retry-After": "1"})
        if sample < config["rate_429"] + config["rate_5xx"]:
            return self.respond(503, {"error": "injected 503"})
        if sample < config["rate_429"] + config["rate_5xx"] + config["rate_slow"]:
            time.sleep(31)
        start, end = iso(timestamp(query["updated_after"])), iso(timestamp(query["updated_before"]))
        if timestamp(end) <= timestamp(start) or timestamp(end) - timestamp(start) > timedelta(days=1):
            raise ValueError("window must be positive and at most 24 hours; backfill hourly windows")
        size = int(query.get("page_size", 500))
        if not 1 <= size <= 5000:
            raise ValueError("page_size must be between 1 and 5000")
        page = 0
        if query.get("page_token"):
            token = unsigned(query["page_token"])
            identity, page = token["snapshot"], token["page"]
            manifest = committed(source, "snapshots/" + identity, verify_objects=False)
            if not manifest or (manifest["start"], manifest["end"], manifest["size"]) != (start, end, size):
                raise ValueError("page token does not match query")
        else:
            identity, manifest = snapshot(start, end, size, self.headers.get("X-Request-Id", "interactive"))
        if not isinstance(page, int) or not 0 <= page < len(manifest["objects"]):
            raise ValueError("page outside snapshot")
        rows = read_json(source, manifest["objects"][page]["key"])
        if config["duplicates"] and page and rows:
            prior = read_json(source, manifest["objects"][page - 1]["key"])
            if prior:
                rows = [prior[-1]] + rows
        next_page = signed({"snapshot": identity, "page": page + 1}) if page + 1 < len(manifest["objects"]) else None
        self.respond(200, {"data": rows, "next_page_token": next_page})

    def status(self, path):
        from .warehouse import Warehouse
        parts = path.strip("/").split("/")
        warehouse = Warehouse()
        if len(parts) == 5 and parts[:2] == ["v1", "datasets"] and parts[3] == "partitions":
            result = warehouse.partition_status(parts[2], parts[4])
            return self.respond(200 if result else 404, result or {"error": "partition unknown"})
        if len(parts) == 4 and parts[:2] == ["v1", "datasets"] and parts[3] == "freshness":
            return self.respond(200, warehouse.freshness(parts[2]))
        self.respond(404, {"error": "not found"})

    def lookup(self, customer_id):
        from .warehouse import Warehouse
        warehouse = Warehouse()
        who = "denied"
        try:
            if os.getenv("LOCAL_ROOT"):
                supplied = self.headers.get("Authorization", "")
                expected = os.environ.get("LOCAL_SUPPORT_TOKEN")
                if not expected or not hmac.compare_digest(supplied, "Bearer " + expected):
                    raise PermissionError()
                who = "local-support"
            else:
                from google.auth.transport import requests
                from google.oauth2 import id_token
                supplied = self.headers.get("Authorization", "").removeprefix("Bearer ")
                claims = id_token.verify_oauth2_token(supplied, requests.Request(), os.environ["SERVICE_AUDIENCE"])
                who = claims.get("email") or claims["sub"]
                # Cloud Run IAM grants invocation only to the support group. The signed
                # token establishes the individual caller for the immutable audit record.
            result = warehouse.lookup(customer_id)
            warehouse.audit(who, customer_id, "FOUND" if result else "NOT_FOUND")
            return self.respond(200 if result else 404, result or {"error": "customer not found"})
        except Exception:
            warehouse.audit(who, customer_id, "DENIED_OR_FAILED")
            raise


def serve():
    configure_logging()
    server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("PORT", "8080"))), Handler)
    server.sequence = 0
    logging.info("service started")
    server.serve_forever()
