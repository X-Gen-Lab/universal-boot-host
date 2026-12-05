"""Use the same preflight, journal and result verification as the desktop client."""

import argparse
import json
import sys
from .api import Station
from .deployment import commands
from .jobs import DeploymentService
from .runtime import RuntimeStore
from uff_tools.api import verify_release


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workspace", required=True)
    p.add_argument("--station", required=True)
    p.add_argument("--native")
    ops = p.add_subparsers(dest="op", required=True)
    ops.add_parser("import").add_argument("path")
    for op in ("preflight", "upgrade", "abort"):
        cmd = ops.add_parser(op)
        cmd.add_argument("target")
        cmd.add_argument("digest")
        if op != "preflight":
            cmd.add_argument("--confirm-binding", action="store_true")
            cmd.add_argument("--accept-direct", action="store_true")
            cmd.add_argument("--resume", required=op == "abort")
    cmd = ops.add_parser("fleet")
    cmd.add_argument("digest")
    cmd.add_argument("--confirm-binding", action="store_true")
    ops.add_parser("report").add_argument("job")
    commands.add_commands(ops)
    argv = p.parse_args(argv)
    try:
        ws = RuntimeStore(argv.workspace)
        station = Station(argv.station, argv.native)
        jobs = DeploymentService(ws, station)
        rc = 0
        if argv.op in {"fleet-plan", "fleet-run", "fleet-resume"}:
            result, rc = commands.execute(argv, ws, station)
        elif argv.op == "import":
            result = {
                "digest": ws.import_file(
                    argv.path, validate_release=lambda path: verify_release(path, station.policy)
                )
            }
        elif argv.op == "preflight":
            result = jobs.preview(argv.target, argv.digest)
        elif argv.op == "report":
            result = ws.report(argv.job)
        elif argv.op == "fleet":
            done = jobs.fleet(argv.digest, argv.confirm_binding)
            result = {"state": "success" if done else "waiting"}
            rc = 0 if done else 3
        else:
            result = jobs.run(
                argv.target,
                argv.digest,
                binding=argv.confirm_binding,
                direct=argv.accept_direct,
                resume=argv.resume,
                operation=argv.op,
            )
            rc = (
                0
                if result["state"] in {"success", "aborted"}
                else 3
                if result["state"] in {"waiting", "waiting_device", "paused", "interrupted"}
                else 1
            )
        print(json.dumps(result, ensure_ascii=False))
        return rc
    except (OSError, EOFError, ValueError, RuntimeError, KeyError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1
