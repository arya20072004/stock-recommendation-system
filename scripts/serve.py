"""
Run StockIntel for the team: the built web app and the API on one address (docs/deploy/team-server.md).

    python scripts/serve.py              # http://127.0.0.1:8080, on this PC only
    python scripts/serve.py --build      # rebuild the web app first (after changing anything in frontend/)

It listens on this PC only. Teammates reach it through Tailscale, which adds HTTPS. Stop it with Ctrl+C.
`python app.py` with `npm run dev` is still the way to work on the code; it must never be shared.
"""

import argparse
import logging
import os
import subprocess
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

HOST, THREADS, MAX_BODY = "127.0.0.1", 8, 1024 * 1024


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--build", action="store_true", help="rebuild the web app first")
    args = parser.parse_args(argv)
    os.chdir(PROJECT_ROOT)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if args.build:
        npm = "npm.cmd" if os.name == "nt" else "npm"
        if subprocess.run([npm, "run", "build"], cwd=os.path.join(PROJECT_ROOT, "frontend")).returncode:
            print("The web app did not build, so the server was not started.")
            return 1
    from src.web.site import Site, build_problem

    problem = build_problem()
    if problem == "missing":
        print("The web app has not been built. Run: python scripts/serve.py --build")
        return 1
    if problem == "old":
        print("Note: frontend/ has changed since the web app was built. Use --build to include the changes.")

    from waitress import serve

    import app

    print(f"StockIntel is running at http://{HOST}:{args.port} (this PC only). Press Ctrl+C to stop.", flush=True)
    try:
        serve(Site(app.app.wsgi_app), host=HOST, port=args.port, threads=THREADS, ident=None, max_request_body_size=MAX_BODY)
    except OSError as ex:
        print(f"Could not start on port {args.port}: {ex}. Is it already running?")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
