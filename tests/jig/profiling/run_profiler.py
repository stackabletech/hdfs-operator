#!/usr/bin/env python3
# Usage: run_profiler.py <role> <port>
#
# Profiles one role's first pod through the async-profiler servlet Hadoop serves at `/prof`, and
# requires the flame graph to hold samples of that JVM serving the `/jmx` requests sent while it ran.
# A flame graph with no samples is still a 200.
import re
import sys
import time

import requests

EVENT_TYPE = "itimer"
PROFILING_DURATION_IN_SEC = 1
REQUEST_TIMEOUT_IN_SEC = 10


def main(role, port):
    service_url = f"http://hdfs-{role}-default-0.hdfs-{role}-default:{port}"
    print(f"Profiling {service_url}")

    prof_page = requests.get(
        f"{service_url}/prof?event={EVENT_TYPE}&duration={PROFILING_DURATION_IN_SEC}",
        timeout=REQUEST_TIMEOUT_IN_SEC,
    )
    if not prof_page.ok:
        sys.exit(
            f"Profiling could not be started: {prof_page.status_code} from {prof_page.request.url}\n{prof_page.text}"
        )

    refresh_header = prof_page.headers.get("Refresh")
    if refresh_header is None:
        sys.exit(f"No Refresh header naming the flame graph:\n{prof_page.text}")
    refresh_time_in_sec, refresh_path = refresh_header.split(";", 1)
    if int(refresh_time_in_sec) != PROFILING_DURATION_IN_SEC:
        sys.exit(
            f"Refresh after {refresh_time_in_sec}s, expected the profiling duration, {PROFILING_DURATION_IN_SEC}s"
        )
    expected_path = rf"/prof-output-hadoop/async-prof-pid-\d+-{EVENT_TYPE}-\d+\.html"
    if not re.fullmatch(expected_path, refresh_path):
        sys.exit(f"Flame graph path {refresh_path} does not match {expected_path}")

    # An idle JVM gives an itimer profile no samples, so the profile is given something to record.
    # The extra two seconds are a margin for the profiler to write the flame graph.
    requests_sent = 0
    deadline = time.monotonic() + PROFILING_DURATION_IN_SEC + 2
    while time.monotonic() < deadline:
        requests.get(f"{service_url}/jmx", timeout=REQUEST_TIMEOUT_IN_SEC)
        requests_sent += 1

    flamegraph_page = requests.get(
        f"{service_url}{refresh_path}", timeout=REQUEST_TIMEOUT_IN_SEC
    )
    if not flamegraph_page.ok:
        sys.exit(
            f"The flame graph could not be fetched: {flamegraph_page.status_code} from {flamegraph_page.request.url}"
        )
    flamegraph = flamegraph_page.text

    # async-profiler's HTML writes the root frame as `f(0,0,<samples>,...,'all')`.
    root = re.search(r"^f\(0,0,(\d+),\d+,'all'\)$", flamegraph, re.MULTILINE)
    if root is None:
        sys.exit(f"No root frame in the flame graph:\n{flamegraph[-500:]}")
    samples = int(root.group(1))
    jmx_frames = len(re.findall(r"'org/apache/hadoop/jmx/JMXJsonServlet\.", flamegraph))
    print(
        f"{samples} samples, {jmx_frames} frames of JMXJsonServlet, {requests_sent} requests to /jmx"
    )
    if samples == 0:
        sys.exit("The flame graph holds no samples")
    if jmx_frames == 0:
        sys.exit(
            "No sample shows the /jmx requests sent while profiling, so the profile is not of this JVM"
        )


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
