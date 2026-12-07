#!/usr/bin/env python3
"""Lightweight local mock Pricing REST API for Step 5 ingestion tests."""

import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

PRICING_DIR = Path(__file__).resolve().parent.parent / "sample-data" / "pricing" / "generated"


def load_all_items() -> list[dict]:
    items = []
    for path in sorted(PRICING_DIR.glob("prices_page_*.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        items.extend(data.get("items", []))
    return items


class PricingHandler(BaseHTTPRequestHandler):
    api_key = "dev-pricing-key"
    fail_first_request = False
    _failed_once = False

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path != "/prices":
            self.send_error(404, "Not Found")
            return

        auth = self.headers.get("Authorization", "")
        x_key = self.headers.get("X-API-Key", "")
        if self.api_key and auth != f"Bearer {self.api_key}" and x_key != self.api_key:
            self.send_response(401)
            self.end_headers()
            self.wfile.write(b'{"error":"Unauthorized"}')
            return

        if PricingHandler.fail_first_request and not PricingHandler._failed_once:
            PricingHandler._failed_once = True
            self.send_response(503)
            self.end_headers()
            self.wfile.write(b'{"error":"Simulated transient error"}')
            return

        qs = parse_qs(parsed.query)
        try:
            page = int(qs.get("page", ["1"])[0])
            page_size = int(qs.get("page_size", ["1000"])[0])
            if page < 1 or page_size < 1:
                raise ValueError("page and page_size must be >= 1")
        except ValueError as exc:
            self.send_response(400)
            self.end_headers()
            self.wfile.write(json.dumps({"error": str(exc)}).encode("utf-8"))
            return

        items = load_all_items()
        total_pages = max(1, (len(items) + page_size - 1) // page_size)
        slice_items = items[(page - 1) * page_size : page * page_size]

        body = json.dumps(
            {
                "page": page,
                "page_size": page_size,
                "total_pages": total_pages,
                "items": slice_items,
            }
        ).encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local mock Pricing API")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8089)
    parser.add_argument("--api-key", default="dev-pricing-key")
    parser.add_argument("--fail-first-503", action="store_true")
    args = parser.parse_args()

    PricingHandler.api_key = args.api_key
    PricingHandler.fail_first_request = args.fail_first_503
    server = HTTPServer((args.host, args.port), PricingHandler)
    print(f"Mock Pricing API listening on http://{args.host}:{args.port}/prices")
    server.serve_forever()


if __name__ == "__main__":
    main()
