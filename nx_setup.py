"""
nx_setup.py — NX Meta analytics overlay setup helper.

Supports two modes:
  1. stub   (default) — uses the pre-installed Stub Analytics Plugin with
                         pre-generated stream.json files (no REST-only engine needed)
  2. rest             — uses a REST-only analytics engine (requires NX Meta to
                         support POST /rest/v4/analytics/engines, which NX Meta
                         6.1.x blocks; kept for future compatibility)

Stub mode usage (recommended):
    python3 nx_setup.py                          # full auto setup
    python3 nx_setup.py --list-devices           # inspect device list only
    python3 nx_setup.py --list-engines           # show analytics engines

Prerequisites for stub mode:
    sudo cp /opt/networkoptix-metavms/mediaserver/bin/plugins_optional/stub_analytics_plugin/libstub_analytics_plugin.so \\
            /opt/networkoptix-metavms/mediaserver/bin/plugins/
    sudo systemctl restart networkoptix-metavms-mediaserver
    python3 gen_streams.py      # generate stream1_stream.json, stream2_stream.json
"""

import argparse
import json
import os
import sys

from nx_overlay import NXMetaClient


# ---------------------------------------------------------------------------
# Config helpers
# ---------------------------------------------------------------------------

def load_config(path: str) -> dict:
    with open(path) as f:
        return json.load(f)


def save_config(path: str, cfg: dict) -> None:
    with open(path, "w") as f:
        json.dump(cfg, f, indent=2)
    print(f"\nconfig.json updated: {path}")


def print_devices(devices: list) -> None:
    print(f"\n{'IDX':<5} {'NAME':<30} {'STATUS':<12} {'ID'}")
    print("-" * 90)
    for i, d in enumerate(devices):
        name   = d.get("name") or d.get("id", "")
        status = d.get("status", "")
        did    = d.get("id", "")
        print(f"{i:<5} {name:<30} {status:<12} {did}")


def find_device_for_stream(devices: list, stream_suffix: str) -> str:
    for d in devices:
        url  = d.get("url") or d.get("sourceUrl") or ""
        name = d.get("name") or ""
        if stream_suffix in url or stream_suffix in name:
            return d["id"]
    return ""


def prompt_device_id(devices: list, stream_label: str) -> str:
    print(f"\nSelect device for {stream_label}:")
    print_devices(devices)
    while True:
        raw = input(f"  Enter index (0-{len(devices)-1}) or paste device ID: ").strip()
        if raw.isdigit():
            idx = int(raw)
            if 0 <= idx < len(devices):
                return devices[idx]["id"]
        elif any(d["id"] == raw for d in devices):
            return raw
        print("  Invalid selection, try again.")


# ---------------------------------------------------------------------------
# Stub plugin helpers
# ---------------------------------------------------------------------------

STUB_OBJECT_STREAMER_NAME = "stub, object streamer"

def find_stub_engine(engines: list) -> dict | None:
    """Find the Stub, Object Streamer engine in the engines list."""
    for e in engines:
        if e.get("name", "").lower().strip() == STUB_OBJECT_STREAMER_NAME:
            return e
    return None


def enable_device_agent(client: NXMetaClient, engine_id: str, device_id: str) -> str:
    """PATCH device agent to isEnabled=true. Returns agent id."""
    path = f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{device_id}"
    resp = client._request("PATCH", path, json={"isEnabled": True})
    data = resp.json()
    return data.get("id") or device_id


def set_device_agent_settings(
    client: NXMetaClient,
    engine_id: str,
    agent_id: str,
    stream_file: str,
    manifest_file: str,
) -> None:
    """Set the stream file and manifest file paths on the device agent settings."""
    path = f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{agent_id}/settings"
    settings = {
        "stub.objectStreamer.streamFile":   stream_file,
        "stub.objectStreamer.manifestFile": manifest_file,
    }
    try:
        resp = client._request("PATCH", path, json=settings)
        print(f"    settings -> {resp.status_code if hasattr(resp, 'status_code') else 'OK'}")
    except Exception as exc:
        # Settings via REST may not work on all versions — print manual instructions
        print(f"    WARNING: could not set settings via REST ({exc})")
        print(f"    Manual step: In NX Meta Desktop → Camera → Plugins →")
        print(f"      Stub Analytics Plugin → set Stream File: {stream_file}")
        print(f"      and Manifest File: {manifest_file}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="NX Meta analytics overlay setup")
    parser.add_argument("--config",        default="config.json")
    parser.add_argument("--list-devices",  action="store_true")
    parser.add_argument("--list-engines",  action="store_true")
    parser.add_argument("--dry-run",       action="store_true")
    args = parser.parse_args()

    cfg_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), args.config)
    if not os.path.exists(cfg_path):
        print(f"ERROR: config file not found: {cfg_path}")
        sys.exit(1)

    base = os.path.dirname(cfg_path)
    cfg  = load_config(cfg_path)
    client = NXMetaClient(cfg["nx_meta"])

    # ---- Step 1: Login -------------------------------------------------------
    print(f"\nConnecting to https://{cfg['nx_meta']['host']}:{cfg['nx_meta']['port']} ...")
    try:
        client.login()
    except Exception as exc:
        print(f"ERROR: Login failed — {exc}")
        sys.exit(1)
    print("Login successful.")

    # ---- Step 2: Get devices -------------------------------------------------
    try:
        devices = client.get_devices()
    except Exception as exc:
        print(f"ERROR: Could not fetch devices — {exc}")
        sys.exit(1)

    if args.list_devices:
        print_devices(devices)
        client.logout()
        return

    # ---- Step 3: Get engines -------------------------------------------------
    try:
        engines = client.get_engines()
    except Exception as exc:
        print(f"ERROR: Could not fetch engines — {exc}")
        sys.exit(1)

    if args.list_engines:
        print(f"\n{'NAME':<35} {'TYPE':<8} {'ID'}")
        print("-" * 90)
        for e in engines:
            print(f"{e.get('name','?'):<35} {'sdk':<8} {e.get('id','?')}")
        client.logout()
        return

    # ---- Step 4: Find stub plugin engine -------------------------------------
    stub_engine = find_stub_engine(engines)
    if not stub_engine:
        print("\nERROR: Stub Analytics Plugin not found in engines list.")
        print("\nInstall it with these two commands (requires sudo):")
        print("  sudo cp /opt/networkoptix-metavms/mediaserver/bin/plugins_optional/stub_analytics_plugin/libstub_analytics_plugin.so \\")
        print("          /opt/networkoptix-metavms/mediaserver/bin/plugins/")
        print("  sudo systemctl restart networkoptix-metavms-mediaserver")
        print("\nThen run this script again.")
        client.logout()
        sys.exit(1)

    engine_id = stub_engine["id"]
    print(f"\nFound Stub Analytics Plugin: {stub_engine['name']}  id={engine_id}")
    cfg["analytics"]["engine_id"] = engine_id

    # ---- Step 5: Match devices to streams ------------------------------------
    stream_keys = list(cfg["streams"].keys())
    for skey in stream_keys:
        existing_id = cfg["streams"][skey].get("device_id", "")
        if existing_id:
            print(f"\n{skey}: using existing device_id from config: {existing_id}")
            continue
        auto_id = find_device_for_stream(devices, skey)
        if auto_id:
            cfg["streams"][skey]["device_id"] = auto_id
            matched_name = next((d.get("name","") for d in devices if d["id"] == auto_id), "")
            print(f"\n{skey}: auto-matched device '{matched_name}' → {auto_id}")
        else:
            print(f"\nCould not auto-match a device for {skey}.")
            cfg["streams"][skey]["device_id"] = prompt_device_id(devices, skey)

    # ---- Step 6: Enable device agents + configure stream files ---------------
    for skey in stream_keys:
        device_id = cfg["streams"][skey]["device_id"]
        stream_file   = os.path.join(base, f"{skey}_stream.json")
        manifest_file = os.path.join(base, "device_agent_manifest.json")

        if not os.path.exists(stream_file):
            print(f"\nWARNING: {stream_file} not found — run: python3 gen_streams.py")

        print(f"\nEnabling stub plugin on {skey} (device_id={device_id}) ...")
        if not args.dry_run:
            try:
                agent_id = enable_device_agent(client, engine_id, device_id)
                cfg["streams"][skey]["device_agent_id"] = agent_id
                print(f"  Enabled. agent_id={agent_id}")

                set_device_agent_settings(client, engine_id, agent_id, stream_file, manifest_file)
            except Exception as exc:
                print(f"  ERROR: {exc}")
        else:
            print(f"  [dry-run] would enable agent for device {device_id}")

    # ---- Step 7: Save config -------------------------------------------------
    if not args.dry_run:
        save_config(cfg_path, cfg)
    else:
        print("\n[dry-run] config.json not modified")

    # ---- Summary -------------------------------------------------------------
    print("\n" + "=" * 60)
    print("SETUP SUMMARY")
    print("=" * 60)
    print(f"  Engine    : {stub_engine['name']}  ({engine_id})")
    for skey in stream_keys:
        s = cfg["streams"][skey]
        print(f"\n  {skey}:")
        print(f"    device_id       : {s.get('device_id','(not set)')}")
        print(f"    device_agent_id : {s.get('device_agent_id','(not set)')}")
        print(f"    stream_file     : {os.path.join(base, skey + '_stream.json')}")
    print(f"\n  manifest_file : {os.path.join(base, 'device_agent_manifest.json')}")
    print("\nIf device agent settings could not be set via REST, configure them")
    print("manually in NX Meta Desktop → Camera → Plugins → Stub Analytics Plugin.")
    print("\nSetup complete.  Run:  python3 enc_cpu.py")
    print("=" * 60)

    client.logout()


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s: %(message)s")
    main()
