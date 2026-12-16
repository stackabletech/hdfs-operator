#!/usr/bin/env bash
# Usage: http_as.sh <user> <target> <path>
#
# Sends GET https://<target><path> and prints `HTTP <status> <url>`, exiting 0 only on 200.
# <user> is a principal in the client's keytab, whose ticket goes along through SPNEGO, or `-` for
# a request without credentials. <target> is `host:port`, or `discovered-namenode-<i>` for the
# i-th namenode HTTPS address in the discovery ConfigMap, the address clients use.
set -euo pipefail

user=$1
target=$2
path=$3

if [[ $target == discovered-namenode-* ]]; then
  index=${target#discovered-namenode-}
  mapfile -t discovered < <(grep -A1 '<name>dfs.namenode.https-address\.' /stackable/conf/hdfs/hdfs-site.xml |
    grep -oP '(?<=<value>)[^<]+')
  if ((index >= ${#discovered[@]})); then
    echo "the discovery ConfigMap has ${#discovered[@]} namenode HTTPS addresses, no number $index" >&2
    exit 2
  fi
  target=${discovered[$index]}
fi
url=https://$target$path

negotiate=()
if [[ $user != - ]]; then
  principal=$(klist -k /stackable/kerberos/keytab | awk -v prefix="$user/" 'index($2, prefix) == 1 { print $2; exit }')
  if [[ -z $principal ]]; then
    echo "no principal for $user in the keytab" >&2
    exit 2
  fi
  export KRB5CCNAME=FILE:/tmp/krb5cc_http_$user
  kinit -kt /stackable/kerberos/keytab "$principal"
  negotiate=(--negotiate --user :)
fi

# `-q` first, so the image's ~/.curlrc, whose `fail` option hides the status, is not read.
status=$(curl -q --silent --insecure --output /dev/null --write-out '%{http_code}' "${negotiate[@]}" "$url")
echo "HTTP $status $url"
[[ $status == 200 ]]
