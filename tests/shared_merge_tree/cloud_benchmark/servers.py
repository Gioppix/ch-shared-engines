#!/usr/bin/env python3
"""Writes the configuration of our servers and Keepers for one session. These files are all that differs from the defaults of the program.

  servers.py machines.json out/      out/<name>/config.xml and users.xml for each machine

machines.json: {"data": [{"name": "data1", "address": "10.0.0.1"}, ...], "keeper": [...], "client": "10.0.0.9", "endpoint": "https://...s3.../prefix/",
"region": "us-east-1", "cache_gib": 180, "password_sha256": "...", "secret": "...", "root": "/data/clickhouse"}. The machines reach the bucket by
their role. With `certificate` and `private_key`, the paths of two files on the data nodes, the servers also accept TLS. The certificate can be
signed by itself, then the client finds it with SSL_CERT_FILE. Only for a test, a machine has `ports` and `root` of its own, and `access_key_id`
and `secret_access_key` are given.
"""
import json
from pathlib import Path
import sys
import xml.etree.ElementTree as ET

PORTS = {"tcp": 9000, "http": 8123, "https": 8443, "interserver": 9009, "keeper": 9181, "raft": 9234}


def fill(parent, values):
    for name, value in values.items():
        for item in value if isinstance(value, list) else [value]:
            node = ET.SubElement(parent, name)
            if isinstance(item, dict):
                fill(node, item)
            else:
                node.text = str(item)


def save(path, values):
    root = ET.Element("clickhouse")
    fill(root, values)
    ET.indent(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(ET.tostring(root, encoding="unicode") + "\n")


def main(machines, out):
    def port(machine, name):
        return machine.get("ports", PORTS)[name]

    for number, machine in enumerate(machines["keeper"], 1):
        root = machine.get("root", machines["root"])
        save(out / machine["name"] / "config.xml", {
            "listen_host": machine["address"], "path": f"{root}/",
            "logger": {"level": "information", "log": f"{root}/server.log", "errorlog": f"{root}/server.err.log", "size": "100M", "count": 3},
            "keeper_server": {
                "server_id": number, "tcp_port": port(machine, "keeper"), "log_storage_path": f"{root}/log", "snapshot_storage_path": f"{root}/snapshots",
                "coordination_settings": {"operation_timeout_ms": 10000, "session_timeout_ms": 30000, "raft_logs_level": "warning"},
                "raft_configuration": {"server": [{"id": index, "hostname": other["address"], "port": port(other, "raft")}
                                                  for index, other in enumerate(machines["keeper"], 1)]}}})

    credentials = {name: machines[name] for name in ("access_key_id", "secret_access_key") if name in machines}
    tls = lambda machine: {
        "https_port": port(machine, "https"),
        "openSSL": {"server": {"certificateFile": machines["certificate"], "privateKeyFile": machines["private_key"], "verificationMode": "none",
                               "loadDefaultCAFile": "false", "cacheSessions": "true", "disableProtocols": "sslv2,sslv3", "preferServerCiphers": "true"}}
    } if "certificate" in machines else {}
    log = lambda name: {"database": "system", "table": name, "flush_interval_milliseconds": 1000}
    for machine in machines["data"]:
        root = machine.get("root", machines["root"])
        save(out / machine["name"] / "config.xml", {
            "listen_host": machine["address"], "tcp_port": port(machine, "tcp"), "http_port": port(machine, "http"),
            **tls(machine),
            "interserver_http_port": port(machine, "interserver"), "interserver_http_host": machine["address"], "interserver_listen_host": machine["address"],
            "path": f"{root}/", "tmp_path": f"{root}/tmp/", "user_files_path": f"{root}/user_files/", "format_schema_path": f"{root}/format_schemas/",
            "access_control_path": f"{root}/access/", "users_config": "users.xml", "default_profile": "default", "default_database": "default",
            "filesystem_caches_path": f"{root}/caches/",
            "logger": {"level": "information", "log": f"{root}/server.log", "errorlog": f"{root}/server.err.log", "size": "100M", "count": 5},
            "query_log": log("query_log"), "part_log": log("part_log"),
            "macros": {"shard": "01", "replica": machine["name"], "cluster": "bench"},
            "zookeeper": {"node": [{"host": other["address"], "port": port(other, "keeper")} for other in machines["keeper"]]},
            "distributed_ddl": {"path": "/clickhouse/task_queue/ddl"},
            "remote_servers": {"bench": {"secret": machines["secret"], "shard": {"replica": [
                {"host": other["address"], "port": port(other, "tcp")} for other in machines["data"]]}}},
            "storage_configuration": {
                "disks": {
                    "s3_disk": {"type": "s3", "endpoint": machines["endpoint"], "region": machines["region"],
                                "use_environment_credentials": 0 if credentials else 1, **credentials},
                    "s3_cache": {"type": "cache", "disk": "s3_disk", "path": f"{root}/caches/s3/", "max_size": f"{machines['cache_gib']}Gi"}},
                "policies": {"s3_cache": {"volumes": {"main": {"disk": "s3_cache"}}}}}})
        networks = {"ip": [machines["client"], *sorted({other["address"] for other in machines["data"]})]}
        save(out / machine["name"] / "users.xml", {
            "profiles": {"default": {}}, "quotas": {"default": {}},
            "users": {"default": {"password_sha256_hex": machines["password_sha256"], "profile": "default", "quota": "default", "networks": networks}}})


if __name__ == "__main__":
    main(json.loads(Path(sys.argv[1]).read_text()), Path(sys.argv[2]))
