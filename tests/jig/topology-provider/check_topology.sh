#!/usr/bin/env bash
# Usage: check_topology.sh <datanode pod>=<rack>...
#
# Asks the namenode which rack each datanode is in, as `hdfs dfsadmin -printTopology` reports it,
# and requires exactly the datanodes given, each in its rack and in service.
set -euo pipefail

principal=$(klist -k /stackable/kerberos/keytab | awk 'index($2, "admin/") == 1 { print $2; exit }')
# The discovery ConfigMap names the namenodes' principal as `nn/...@${env.KERBEROS_REALM}`.
realm=$(grep -oP 'default_realm = \K.*' /stackable/kerberos/krb5.conf)
export KERBEROS_REALM=$realm
export KRB5CCNAME=FILE:/tmp/krb5cc_admin
kinit -kt /stackable/kerberos/keytab "$principal"

topology=$(hdfs dfsadmin -printTopology)
echo "$topology"

# One `<pod> <rack> <state>` line per datanode, from blocks of a `Rack: <rack>` line followed by one
# line per datanode in it, `<pod>-listener.<namespace>.svc.cluster.local:<port> <state>`.
actual=$(awk '/^Rack: / { rack = $2; next } NF {
  host = $1; sub(/\..*/, "", host); sub(/-listener$/, "", host)
  state = $0; sub(/^ *[^ ]+ /, "", state)
  print host, rack, state
}' <<<"$topology" | sort)
expected=$(for pair in "$@"; do echo "${pair%%=*} ${pair#*=} In Service"; done | sort)

if [[ "$actual" != "$expected" ]]; then
  echo "The datanodes are not in the racks expected. The namenode reports:" >&2
  echo "$actual" >&2
  echo "Expected:" >&2
  echo "$expected" >&2
  exit 1
fi
