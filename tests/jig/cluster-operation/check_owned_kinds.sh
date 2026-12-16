#!/usr/bin/env bash
# Usage: check_owned_kinds.sh <namespace>
#
# Runs where jig runs, not in a pod. Fails when an object carries the operator's labels for hdfs
# and has the HdfsCluster as controller owner, but its kind is not one delete-owned-resources
# sweeps. The kinds come from the API server rather than a list, so a kind the operator starts
# applying fails here until a `delete:` step is added for it, instead of going untested.
#
# A kind that cannot be listed, such as one behind an APIService that is down, is reported and
# skipped, because it says nothing about the operator.

set -euo pipefail

NAMESPACE="$1"
SELECTOR="app.kubernetes.io/instance=hdfs,app.kubernetes.io/managed-by=hdfs.stackable.tech_hdfs-controller"
OWNER="HdfsCluster/hdfs"
SWEPT=(
  configmaps
  poddisruptionbudgets.policy
  rolebindings.rbac.authorization.k8s.io
  serviceaccounts
  services
  statefulsets.apps
)

unswept=()
for kind in $(kubectl api-resources --verbs=list,delete --namespaced -o name | sort); do
  if ! owners=$(kubectl get -n "${NAMESPACE}" "${kind}" -l "${SELECTOR}" \
    -o jsonpath='{range .items[*]}{.metadata.ownerReferences[?(@.controller==true)].kind}/{.metadata.ownerReferences[?(@.controller==true)].name}{"\n"}{end}' 2>&1); then
    echo "[WARN] could not list ${kind}, skipped: ${owners}"
    continue
  fi

  if grep -qxF "${OWNER}" <<<"${owners}" && ! printf '%s\n' "${SWEPT[@]}" | grep -qxF "${kind}"; then
    unswept+=("${kind}")
  fi
done

if ((${#unswept[@]} > 0)); then
  echo "[ERROR] owned by ${OWNER} but not swept by delete-owned-resources: ${unswept[*]}" >&2
  exit 1
fi
echo "[SUCCESS] every kind owned by ${OWNER} is swept"
