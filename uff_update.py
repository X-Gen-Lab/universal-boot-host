"""UFF host updater. Legacy SDK imports remain available here."""
import argparse
import json
from pathlib import Path
import struct
import sys

from uff_host.protocol import (HEADER, BODY_MAX, FRAME_MAX, ProtocolError, DeviceError, frame, decode,
    PHASES, RESULTS, STRATEGIES, SLOTS, INFO, CAPS, SLOT, STATUS, BEGIN, WRITE, END, ACTIVATE,
    ABORT, REBOOT, RESULT, IMAGE)
from uff_host.link import fragments, CanAssembler, take_frame
from uff_host.transport import StreamTransport, CanTransport, open_client, wait_fd
from uff_host.update import Client


def host_version():
    """Return the repository SemVer, preserving prerelease and build spelling."""
    source = Path(__file__).resolve().parent
    if (source / "pyproject.toml").is_file() and (source / "VERSION").is_file():
        return (source / "VERSION").read_text(encoding="ascii").strip()
    from importlib.metadata import distribution
    dist = distribution("universal-boot-host")
    for name in dist.files or ():
        if tuple(name.parts[-3:]) == ("share", "universal-boot-host", "VERSION"):
            return Path(dist.locate_file(name)).read_text(encoding="ascii").strip()
    raise RuntimeError("the installed UFF host SemVer file is missing")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=host_version())
    link = parser.add_mutually_exclusive_group(required=True)
    link.add_argument("--native", help="path to the file-backed uff_native binary")
    link.add_argument("--stdio-command", help="JSON argv for a trusted local stdio device")
    link.add_argument("--tty", help="POSIX UART or USB CDC ACM device")
    link.add_argument("--tcp", help="trusted TCP endpoint HOST:PORT or [IPv6]:PORT")
    link.add_argument("--ble", help="BLE device address or platform UUID (optional bleak dependency)")
    parser.add_argument("--ble-pair", action="store_true", help="explicitly request OS BLE pairing")
    link.add_argument("--can", help="configured Linux SocketCAN interface")
    parser.add_argument("--baud", type=int, default=115200)
    parser.add_argument("--tx-id", type=lambda n: int(n, 0), default=0x601)
    parser.add_argument("--rx-id", type=lambda n: int(n, 0), default=0x581)
    parser.add_argument("--mtu", type=int, choices=(8, 64), default=8)
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--flash", help="Native persistent NOR file")
    parser.add_argument("--public-key", help="Native trusted raw SEC1 public key")
    parser.add_argument("--maintenance", action="store_true", help="authorize Native maintenance")
    parser.add_argument("--strategy", choices=tuple(s.lower() for s in STRATEGIES), default="copy")
    parser.add_argument("--self-test", choices=("manual", "pass", "rollback"), default="manual",
                        help="Native local simulated application behavior")
    parser.add_argument("--transaction", type=lambda n: int(n, 0))
    sub = parser.add_subparsers(dest="operation", required=True)
    for op in ("info", "capabilities", "status", "result", "image", "activate", "abort", "reboot"):
        sub.add_parser(op)
    sub.add_parser("slot").add_argument("role", choices=[s.lower() for s in SLOTS])
    for op in ("prepare", "upgrade"):
        sub.add_parser(op).add_argument("image_file", type=Path)
    args = parser.parse_args(argv)
    command = endpoint = channel = None
    try:
        if args.native:
            if not args.flash or not args.public_key:
                parser.error("--native needs --flash and --public-key")
            command = [args.native, "--flash", args.flash, "--public-key", args.public_key,
                       "--strategy", args.strategy, "--self-test", args.self_test]
            if args.maintenance:
                command.append("--maintenance")
        elif args.stdio_command:
            command = json.loads(args.stdio_command)
        elif args.tcp:
            from urllib.parse import urlsplit
            uri = urlsplit("//" + args.tcp)
            if not uri.hostname or uri.port is None or uri.username or uri.path or uri.query or uri.fragment:
                raise ValueError("expected TCP HOST:PORT or [IPv6]:PORT")
            endpoint = (uri.hostname, uri.port)
        elif args.can:
            channel = args.can, args.tx_id, args.rx_id, args.mtu
        with open_client(command=command, tcp=endpoint, tty=args.tty, can=channel,
                         ble={"address": args.ble, "pair": args.ble_pair} if args.ble else None,
                         timeout=args.timeout, baud=args.baud) as client:
            op = args.operation
            if op == "slot":
                result = client.slot_info(args.role)
            elif op in ("prepare", "upgrade"):
                result = getattr(client, op)(args.image_file, args.transaction)
            elif op in ("activate", "abort", "reboot"):
                getattr(client, op)(args.transaction)
                result = {"accepted": op}
            else:
                read = {"info": client.device_info, "capabilities": client.capabilities,
                        "status": client.status, "result": client.last_result,
                        "image": client.query_image}
                result = read[op]()
        print(json.dumps(result, sort_keys=True))
        if op == "upgrade" and not result["confirmed"]:
            return 1 if result["last_result"] in ("ABORTED", "ROLLED_BACK", "FAILED") else 3
        return 0
    except (OSError, EOFError, ValueError, RuntimeError, struct.error) as exc:
        print(f"uff-update: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
