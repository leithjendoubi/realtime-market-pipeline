"""Show the web page locally: uv run python -m scripts.serve_page [--port 8081]

The page loads its data with fetch(), which browsers refuse for a file opened from disk.
"""

from __future__ import annotations

import argparse

from scripts.page_browser import make_server


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8081)
    server = make_server(parser.parse_args().port)
    print(f"http://localhost:{server.server_port}  (stop with Ctrl+C)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
