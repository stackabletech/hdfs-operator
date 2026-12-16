#!/usr/bin/env bash
# Usage: hdfs_as.sh <user> dfs <hdfs dfs args...>
#        hdfs_as.sh <user> reads-back <hdfs path> <local file>
#        hdfs_as.sh <user> ha
#
# Runs `hdfs dfs` as <user>'s principal from the client's keytab. A refusal is claimed by the step's
# `rejected:`, from the output of `dfs`.
set -euo pipefail

user=$1
expect=$2
shift 2

principal=$(klist -k /stackable/kerberos/keytab | awk -v prefix="$user/" 'index($2, prefix) == 1 { print $2; exit }')
if [[ -z $principal ]]; then
  echo "no principal for $user in the keytab:" >&2
  klist -k /stackable/kerberos/keytab >&2
  exit 1
fi
# The discovery ConfigMap names the namenodes' principal as `nn/...@${env.KERBEROS_REALM}`, which
# a client has to define. `hdfs dfs` gets by without it, `hdfs haadmin` refuses the namenodes.
realm=$(grep -oP 'default_realm = \K.*' /stackable/kerberos/krb5.conf)
export KERBEROS_REALM=$realm
export KRB5CCNAME=FILE:/tmp/krb5cc_$user
kinit -kt /stackable/kerberos/keytab "$principal"

# The discovery ConfigMap does not carry the key, see the datanodes' configOverrides in hdfs.yaml.
hdfs() {
  command hdfs "$1" -D dfs.encrypt.data.transfer.cipher.suites=AES/CTR/NoPadding "${@:2}"
}

case $expect in
  dfs)
    hdfs dfs "$@"
    ;;
  reads-back)
    # The image has neither cmp nor diff.
    actual=$(hdfs dfs -cat "$1")
    expected=$(<"$2")
    if [[ "$actual" != "$expected" ]]; then
      echo "$1 does not match $2. Read back:" >&2
      echo "$actual" >&2
      echo "Expected:" >&2
      echo "$expected" >&2
      exit 1
    fi
    ;;
  ha)
    # One active namenode and one standby.
    states=$(hdfs haadmin -getAllServiceState)
    echo "$states"
    [[ $(grep -cw active <<<"$states") == 1 && $(grep -cw standby <<<"$states") == 1 ]]
    ;;
  *)
    echo "unknown expectation '$expect'" >&2
    exit 2
    ;;
esac
