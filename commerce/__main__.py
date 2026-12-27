import argparse
import json
from .core import configure_logging

parser = argparse.ArgumentParser()
parser.add_argument("command", choices=["serve", "local-demo"])
args = parser.parse_args()
configure_logging()
if args.command == "serve":
    from .api import serve
    serve()
else:
    from .local import demo
    print(json.dumps(demo(), indent=2))
