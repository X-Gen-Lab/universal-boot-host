#!/usr/bin/env python3
"""Reconcile a signed UFR1 release against a deployment under its safety lock."""

import argparse
from contextlib import ExitStack
import fcntl
from pathlib import Path
import subprocess
import sys
import tempfile

from uff_update import host_version
from uff_release import (Deployment, IDENTITY, ReleaseError, atomic_write, canonical,
                         decode_json, limited_read, semver, verify)

MAX_JOURNAL = 65536
QUIESCENT = {"IDLE", "RECOVERY"}
ACTIVE = {"INSTALLING", "TRIAL", "CONFIRMING", "REVERTING"}
NODE_PHASES = {"NEW", "PREPARING", "PREPARED", "ACTIVATING", "WAITING", "CONFIRMED"}


def durable(path, state):
    atomic_write(path, canonical(state))


def load_state(path):
    try:
        return decode_json(limited_read(path, MAX_JOURNAL))
    except FileNotFoundError:
        return None


def new_state(bundle):
    return {"schema": 1, "fleet": bundle.manifest["fleet"],
            "sequence": bundle.manifest["sequence"], "digest": bundle.digest,
            "phase": "HELD", "nodes": {
                name: {"stage": "NEW", "transaction": 0} for name in bundle.order}}


def validate_state(state, bundle):
    if (not isinstance(state, dict) or set(state) != {
            "schema", "fleet", "sequence", "digest", "phase", "nodes"}
            or type(state["schema"]) is not int or state["schema"] != 1
            or state["fleet"] != bundle.manifest["fleet"]
            or type(state["sequence"]) is not int or not 0 < state["sequence"] < 1 << 64
            or not isinstance(state["digest"], str) or len(state["digest"]) != 64
            or state["phase"] not in {"HELD", "UNLOCKING", "COMPLETE"}
            or not isinstance(state["nodes"], dict)):
        raise ReleaseError("invalid or wrong-fleet coordinator journal")
    for node in state["nodes"].values():
        if (not isinstance(node, dict) or set(node) != {"stage", "transaction"}
                or node["stage"] not in NODE_PHASES or type(node["transaction"]) is not int
                or not 0 <= node["transaction"] < 1 << 64):
            raise ReleaseError("invalid coordinator target state")


def confirmed(client, live, fields):
    if live["phase"] != "IDLE" or live["confirmed_manifest_digest"] != fields["manifest_digest"]:
        return False
    info = client.query_image()
    for field in ("manifest_digest", "payload_digest", "version", "security_counter"):
        if info[field] != fields[field]:
            raise ReleaseError("device's confirmed image disagrees with the signed release")
    return True


def admission(bundle, name, client, node):
    fields = bundle.fields[name]
    info = client.device_info()
    if any(info[field] != fields[field] for field in IDENTITY):
        raise ReleaseError(f"{name}: connected device identity mismatch")
    if not fields["hardware_min"] <= info["hardware_revision"] <= fields["hardware_max"]:
        raise ReleaseError(f"{name}: incompatible hardware revision")
    if semver(info["boot_version"]) < semver(fields["minimum_boot"]):
        raise ReleaseError(f"{name}: device boot version is too old")
    live = client.status()
    if confirmed(client, live, fields):
        return live, True
    if node["stage"] == "CONFIRMED":
        raise ReleaseError(f"{name}: a previously confirmed board diverged")
    if live["security_floor"] > fields["security_counter"]:
        raise ReleaseError(f"{name}: device counter would reject the release")
    caps = client.capabilities()
    if (caps["preserves_active_during_download"] is not True
            or caps["max_image"] < len(bundle.images[name])):
        raise ReleaseError(f"{name}: device cannot safely prepare this release")
    if live["phase"] not in QUIESCENT:
        if (not node["transaction"] or live["transaction"] != node["transaction"]
                or live["manifest_digest"] != fields["manifest_digest"]):
            raise ReleaseError(f"{name}: another or unidentified device transaction is active")
    return live, False


def reconcile(bundle, path, open_device, interlock, *, replace_held=False):
    """Run one pass. Return False while a board's own self-test is pending.

    open_device(name) returns a context manager. interlock(verb,fleet,digest)
    must establish a physical or supervisory safe state before returning True.
    A crash or exception leaves the lock held. The caller retains deployment
    ownership between passes; this routine never originates APP confirmation.
    """
    path = Path(path)
    with path.with_name(path.name + ".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = load_state(path)
        fleet = bundle.manifest["fleet"]
        if state is not None:
            validate_state(state, bundle)
            if state["digest"] == bundle.digest:
                if state["sequence"] != bundle.manifest["sequence"] or set(state["nodes"]) != set(bundle.order):
                    raise ReleaseError("journal does not describe this release")
                if state["phase"] == "COMPLETE":
                    return True
            else:
                if bundle.manifest["sequence"] <= state["sequence"]:
                    raise ReleaseError("release replay or sequence reuse")
                if state["phase"] != "COMPLETE":
                    if not replace_held or not set(state["nodes"]) <= set(bundle.order):
                        raise ReleaseError("a held release requires explicit quiescent supersession")
                    if interlock("hold", fleet, state["digest"]) is not True:
                        raise ReleaseError("could not retain the original safety lock")
                    for name in state["nodes"]:
                        with open_device(name) as client:
                            info = client.device_info()
                            if any(info[x] != bundle.fields[name][x] for x in IDENTITY):
                                raise ReleaseError(f"{name}: wrong device during supersession")
                            if client.status()["phase"] not in QUIESCENT:
                                raise ReleaseError(f"{name}: reconcile its active transaction first")
                state = None
        if interlock("hold", fleet, bundle.digest) is not True:
            raise ReleaseError("deployment safety interlock refused the hold")
        if state is None:
            state = new_state(bundle)
            durable(path, state)

        def stage(name, value):
            state["nodes"][name]["stage"] = value
            durable(path, state)

        with ExitStack() as stack:
            clients = {name: stack.enter_context(open_device(name)) for name in bundle.order}
            live = {}
            # Admit the whole cohort before touching any device's persistent state.
            for name in bundle.order:
                node = state["nodes"][name]
                live[name], done = admission(bundle, name, clients[name], node)
                if done:
                    stage(name, "CONFIRMED")

            with tempfile.TemporaryDirectory() as directory:
                for index, name in enumerate(bundle.order):
                    node = state["nodes"][name]
                    if node["stage"] in {"CONFIRMED", "ACTIVATING", "WAITING"}:
                        continue
                    device = clients[name]
                    report = live[name]
                    if report["phase"] == "READY":
                        stage(name, "PREPARED")
                        continue
                    if report["phase"] not in (QUIESCENT | {"DOWNLOADING"}):
                        raise ReleaseError(f"{name}: unexpected pre-activation state")
                    if not node["transaction"]:
                        transaction = max(report["transaction"] + 1, bundle.manifest["sequence"])
                        if transaction >= 1 << 64:
                            raise ReleaseError(f"{name}: device transaction counter exhausted")
                        node["transaction"] = transaction
                    elif (report["phase"] in QUIESCENT and
                          report["transaction"] >= node["transaction"]):
                        raise ReleaseError(f"{name}: prepared transaction was abandoned")
                    stage(name, "PREPARING")
                    image_path = Path(directory) / f"image-{index}"
                    image_path.write_bytes(bundle.images[name])
                    device.prepare(image_path, transaction=node["transaction"])
                    report = device.status()
                    if (report["phase"] != "READY" or report["transaction"] != node["transaction"]
                            or report["manifest_digest"] != bundle.fields[name]["manifest_digest"]):
                        raise ReleaseError(f"{name}: device did not authenticate the prepared image")
                    stage(name, "PREPARED")

            for name in bundle.order:
                device = clients[name]
                node = state["nodes"][name]
                if node["stage"] == "CONFIRMED":
                    continue
                fields = bundle.fields[name]
                report = device.status()
                if confirmed(device, report, fields):
                    stage(name, "CONFIRMED")
                    continue
                if (report["transaction"] != node["transaction"]
                        or report["manifest_digest"] != fields["manifest_digest"]):
                    raise ReleaseError(f"{name}: installed candidate changed")
                if report["phase"] == "READY":
                    if node["stage"] == "WAITING":
                        raise ReleaseError(f"{name}: unexpected return to READY")
                    stage(name, "ACTIVATING")
                    device.activate(node["transaction"])
                    report = device.status()
                if confirmed(device, report, fields):
                    stage(name, "CONFIRMED")
                    continue
                if report["phase"] not in ACTIVE or report["phase"] == "REVERTING":
                    raise ReleaseError(f"{name}: activation did not complete ({report['phase']})")
                if node["stage"] != "WAITING":
                    stage(name, "WAITING")
                # No trial has executed in these states. This also closes the
                # intent/send crash window without resetting a running trial.
                if (report["phase"] == "INSTALLING" or
                        (report["phase"] == "TRIAL" and report["attempts"] == 0)):
                    device.reboot(node["transaction"])
                if not confirmed(device, device.status(), fields):
                    return False
                stage(name, "CONFIRMED")

            # Re-read the complete cohort before releasing the physical lock.
            for name in bundle.order:
                if not confirmed(clients[name], clients[name].status(), bundle.fields[name]):
                    raise ReleaseError(f"{name}: fleet confirmation changed")
        state["phase"] = "UNLOCKING"
        durable(path, state)
        if interlock("release", fleet, bundle.digest) is not True:
            raise ReleaseError("interlock refused release after fleet confirmation")
        state["phase"] = "COMPLETE"
        durable(path, state)
        return True


def run_deployment(bundle, site, path, replace_held=False):
    from uff_update import open_client

    def open_device(name):
        settings = site.targets[name].get("connection")
        if not isinstance(settings, dict):
            raise ReleaseError(f"{name}: one operator-owned connection required")
        transports = set(settings) - {"timeout", "baud"}
        if len(transports) != 1:
            raise ReleaseError(f"{name}: one operator-owned connection required")
        key = transports.pop()
        value = settings[key]
        options = {}
        if "timeout" in settings:
            timeout = settings["timeout"]
            if type(timeout) not in (int, float) or not 0 < timeout <= 3600:
                raise ReleaseError(f"{name}: invalid connection timeout")
            options["timeout"] = timeout
        if "baud" in settings:
            if key != "tty" or type(settings["baud"]) is not int or settings["baud"] <= 0:
                raise ReleaseError(f"{name}: baud applies only to a serial connection")
            options["baud"] = settings["baud"]
        if key == "command":
            if not isinstance(value, list) or not value or not all(isinstance(x, str) for x in value):
                raise ReleaseError(f"{name}: invalid subprocess argv")
        elif key == "tty":
            if not isinstance(value, str):
                raise ReleaseError(f"{name}: expected a tty path")
        elif key == "ble":
            if (not isinstance(value, dict) or not isinstance(value.get("address"), str)
                    or not value["address"] or set(value) - {"address", "pair"}
                    or type(value.get("pair", False)) is not bool):
                raise ReleaseError(f"{name}: expected a GATT address and optional pair flag")
        elif key == "tcp":
            if not isinstance(value, list) or len(value) != 2:
                raise ReleaseError(f"{name}: expected TCP [host, port]")
            value = tuple(value)
        elif key == "can":
            if not isinstance(value, list) or len(value) != 4:
                raise ReleaseError(f"{name}: expected SocketCAN [interface, tx, rx, mtu]")
            value = tuple(value)
        else:
            raise ReleaseError(f"{name}: unsupported connection")
        return open_client(**{key: value}, **options)

    def interlock(verb, fleet, digest):
        command = site.interlock
        if not isinstance(command, list) or not command or not all(isinstance(x, str) for x in command):
            raise ReleaseError("deployment requires an operator-owned interlock argv")
        return subprocess.run([*command, verb, fleet, digest], check=False,
                              timeout=30).returncode == 0

    return reconcile(bundle, path, open_device, interlock, replace_held=replace_held)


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
