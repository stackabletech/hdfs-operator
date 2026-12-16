#!/usr/bin/env python
# Usage:
#   webhdfs.py cluster <hadoop version> <datanodes> <storage types>
#   webhdfs.py write <path> [<storage policy>]
#   webhdfs.py read <path>
#
# Reads hdfs-site.xml from the discovery ConfigMap mounted at HDFS_SITE, so the namenodes are
# reached at the addresses a client is given. `cluster` checks what the namenodes report: the Hadoop
# version they run, one active and one standby, and the datanodes in service per storage type.
# `write` stores a file and reads it back, `read` reads back a file an earlier `write` stored. The
# contents are derived from the path, so `read` needs nothing else.
import sys
import xml.etree.ElementTree as ET

import requests

USER = "user.name=stackable"
HDFS_SITE = "/stackable/conf/hdfs/hdfs-site.xml"


def namenode_addresses() -> list[str]:
    properties = {
        p.findtext("name"): p.findtext("value")
        for p in ET.parse(HDFS_SITE).iter("property")
    }
    nameservice = properties["dfs.nameservices"]
    namenodes = properties[f"dfs.ha.namenodes.{nameservice}"].split(",")
    return [
        properties[f"dfs.namenode.http-address.{nameservice}.{nn}"] for nn in namenodes
    ]


def jmx_bean(address: str, name: str) -> dict:
    response = requests.get(
        f"http://{address}/jmx?qry=Hadoop:service=NameNode,name={name}", timeout=10
    )
    response.raise_for_status()
    return response.json()["beans"][0]


def ha_states(addresses: list[str]) -> dict[str, str]:
    return {a: jmx_bean(a, "NameNodeStatus")["State"] for a in addresses}


def active_namenode(addresses: list[str]) -> str:
    states = ha_states(addresses)
    active = [a for a, state in states.items() if state == "active"]
    if len(active) != 1:
        sys.exit(f"expected one active namenode, got {states}")
    return active[0]


def contents(path: str) -> bytes:
    return f"written by the jig smoke test to {path}\n".encode() * 4096


def check_cluster(
    addresses: list[str], version: str, datanodes: int, storage_types: set[str]
) -> None:
    # `3.5.0-stackable0.0.0-dev`: the product version, then the image's.
    versions = {a: jmx_bean(a, "NameNodeInfo")["SoftwareVersion"] for a in addresses}
    if any(v.split("-")[0] != version for v in versions.values()):
        sys.exit(f"expected Hadoop {version}, the namenodes run {versions}")
    states = ha_states(addresses)
    if sorted(states.values()) != ["active", "standby"]:
        sys.exit(f"expected one active and one standby namenode, got {states}")
    active = active_namenode(addresses)
    stats = {
        s["key"]: s["value"]["nodesInService"]
        for s in jmx_bean(active, "BlockStats")["StorageTypeStats"]
    }
    expected = {t: datanodes for t in storage_types}
    if stats != expected:
        sys.exit(
            f"expected datanodes in service per storage type {expected}, got {stats}"
        )
    print(
        f"namenodes {states} on {versions}, datanodes in service per storage type {stats}"
    )


def write(addresses: list[str], path: str, storage_policy: str | None) -> None:
    active = active_namenode(addresses)
    url = f"http://{active}/webhdfs/v1{path}"
    directory = path.rsplit("/", 1)[0]
    requests.put(
        f"http://{active}/webhdfs/v1{directory}?op=MKDIRS&{USER}", timeout=10
    ).raise_for_status()
    if storage_policy:
        requests.put(
            f"http://{active}/webhdfs/v1{directory}?op=SETSTORAGEPOLICY&storagepolicy={storage_policy}&{USER}",
            timeout=10,
        ).raise_for_status()
    # The namenode answers 307 with the datanode to write to, and requests resends the body there.
    response = requests.put(
        f"{url}?op=CREATE&overwrite=true&{USER}", data=contents(path), timeout=30
    )
    if response.status_code != 201:
        sys.exit(f"CREATE {path} answered {response.status_code}: {response.text}")
    print(f"wrote {len(contents(path))} bytes to {path} through {active}")
    read(addresses, path)
    if storage_policy:
        locations = requests.get(
            f"{url}?op=GETFILEBLOCKLOCATIONS&{USER}", timeout=10
        ).json()["BlockLocations"]["BlockLocation"]
        types = {t for block in locations for t in block["storageTypes"]}
        if not locations or types != {"SSD"}:
            sys.exit(
                f"{path} under {storage_policy} is stored on {types}, expected only SSD"
            )
        print(f"{path} is stored on {types}")


def read(addresses: list[str], path: str) -> None:
    active = active_namenode(addresses)
    response = requests.get(
        f"http://{active}/webhdfs/v1{path}?op=OPEN&{USER}", timeout=30
    )
    if response.status_code != 200:
        sys.exit(f"OPEN {path} answered {response.status_code}: {response.text}")
    if response.content != contents(path):
        sys.exit(
            f"{path} read back {len(response.content)} bytes that differ from what was written"
        )
    print(f"read back {len(response.content)} bytes from {path} through {active}")


def main() -> None:
    addresses = namenode_addresses()
    command, args = sys.argv[1], sys.argv[2:]
    if command == "cluster":
        check_cluster(addresses, args[0], int(args[1]), set(args[2].split(",")))
    elif command == "write":
        write(addresses, args[0], args[1] if len(args) > 1 else None)
    elif command == "read":
        read(addresses, args[0])
    else:
        sys.exit(f"unknown command {command}")


if __name__ == "__main__":
    main()
