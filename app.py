"""Generate Parquet telemetry and measure the work skipped by a range filter."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa

from querycore import DEFAULT_END, DEFAULT_START, GROUP_SIZE, LAYOUTS, MINUTES, SITES, compare, generate_fixture

WEB = Path(__file__).resolve().parent / "web"
ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
}
DATASET = {
    "minuteStart": 0,
    "minuteEnd": MINUTES,
    "defaultStart": DEFAULT_START,
    "defaultEnd": DEFAULT_END,
    "layouts": LAYOUTS,
    "groups": MINUTES // GROUP_SIZE,
    "rows": MINUTES,
}


class DemoServer(ThreadingHTTPServer):
    def __init__(self, port, fixtures):
        self.fixtures = fixtures
        super().__init__(("127.0.0.1", port), DemoHandler)


class DemoHandler(BaseHTTPRequestHandler):
    def respond(self, status, payload, content_type="application/json; charset=utf-8"):
        body = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        try:
            target = urlsplit(self.path)
            if target.path in ASSETS:
                filename, content_type = ASSETS[target.path]
                self.respond(200, (WEB / filename).read_bytes(), content_type)
            elif target.path == "/api/dataset":
                self.respond(200, DATASET)
            elif target.path == "/api/compare":
                if len(target.query) > 120:
                    raise ValueError("The request query is too long.")
                params = parse_qs(target.query, keep_blank_values=True, strict_parsing=True, max_num_fields=4)
                if set(params) - {"start", "end", "layout", "site"} or any(len(values) != 1 for values in params.values()):
                    raise ValueError("Specify start, end, layout, and site at most once.")
                start = params.get("start", [str(DEFAULT_START)])[0]
                end = params.get("end", [str(DEFAULT_END)])[0]
                layout = params.get("layout", ["clustered"])[0]
                site = params.get("site", [None])[0]
                if layout not in LAYOUTS or not all(re.fullmatch(r"[0-9]{1,4}", value) for value in (start, end)):
                    raise ValueError("Choose a supported layout and integer minutes within one day.")
                lower, upper = int(start), int(end)
                if not 0 <= lower < upper <= MINUTES:
                    raise ValueError("Choose a range with 0 ≤ start < end ≤ 1440.")
                if site is not None and site not in SITES:
                    raise ValueError("Choose a site in the demo dataset.")
                self.respond(200, compare(self.server.fixtures[layout], lower, upper, layout, site=site))
            else:
                self.respond(404, {"error": "This route does not exist."})
        except ValueError as error:
            self.respond(400, {"error": str(error)})
        except (BrokenPipeError, ConnectionResetError):
            return
        except (OSError, pa.ArrowException) as error:
            self.log_error("Demo read failed: %s", error)
            self.respond(503, {"error": "The demo file or asset is unavailable."})


def serve(port):
    if not 1 <= port <= 65535:
        raise ValueError("Choose a port from 1 to 65535.")
    with TemporaryDirectory(prefix="coldquery-demo-") as directory:
        fixtures = {layout: Path(directory) / f"{layout}.parquet" for layout in LAYOUTS}
        for layout, file in fixtures.items():
            generate_fixture(file, layout)
        with DemoServer(port, fixtures) as server:
            print(f"ColdQuery is available at http://127.0.0.1:{port}/", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generator = commands.add_parser("generate", help="Create a synthetic dataset.")
    generator.add_argument("output", type=Path)
    generator.add_argument("--layout", choices=LAYOUTS, default="clustered")
    generator.add_argument("--no-stats", action="store_true", help="Omit Parquet statistics to demonstrate safe fallback.")
    query = commands.add_parser("compare", help="Run both scans over a local Parquet file.")
    query.add_argument("file", type=Path)
    query.add_argument("start", type=int)
    query.add_argument("end", type=int)
    query.add_argument("--site", help="Match an exact site alongside the minute range.")
    dashboard = commands.add_parser("serve", help="Start the local synthetic workbench.")
    dashboard.add_argument("--port", type=int, default=8203)
    args = parser.parse_args()
    try:
        if args.command == "serve":
            serve(args.port)
        elif args.command == "generate":
            generate_fixture(args.output, args.layout, statistics=not args.no_stats)
            print(f"Created {args.output}")
        else:
            report = compare(args.file, args.start, args.end, site=args.site)
            print(json.dumps(report, indent=2))
            return 0 if report["equal"] else 1
        return 0
    except (ValueError, OSError, pa.ArrowException) as error:
        print(f"ColdQuery: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
