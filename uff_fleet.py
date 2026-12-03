"""CLI and compatibility exports for the UFR1 coordinator."""
import argparse
from pathlib import Path
import subprocess
import sys
from uff_update import host_version
from uff_release import Deployment, verify
from uff_host.fleet import (durable, load_state, new_state, validate_state, confirmed, admission,
                            reconcile, run_deployment, MAX_JOURNAL, QUIESCENT, ACTIVE, NODE_PHASES)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=host_version())
    parser.add_argument("package", type=Path)
    parser.add_argument("--deployment", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--replace-held", action="store_true",
                        help="replace a quiescent held release with a higher signed sequence")
    args = parser.parse_args()
    try:
        site = Deployment.load(args.deployment)
        bundle = verify(args.package, site)
        done = run_deployment(bundle, site, args.state, args.replace_held)
        print("CONFIRMED" if done else "HELD")
        return 0 if done else 3
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
