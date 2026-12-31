#!/usr/bin/env bash
# Only run inside the dedicated, unprivileged systemd service from mirror-catalog.yml.
set -euo pipefail
export PAGER=cat
leaf=$(awk -F: '$1 == 0 {print $3}' /proc/self/cgroup)
[[ "$leaf" == /*.service/controller && "$(id -u)" != 0 ]]
parent="/sys/fs/cgroup${leaf%/controller}"
[[ -O "$parent/cgroup.subtree_control" && -z "$(cat "$parent/cgroup.procs")" ]]
echo +memory > "$parent/cgroup.subtree_control"
images=$1
shift
if [[ -n "$images" ]]; then
  python3 e2e/run_mirror_upgrade.py --cgroup-parent "$parent" --images "$images"
fi
python3 e2e/run_mirror_acceptance.py --cgroup-parent "$parent" --checkpoints --catalog-backend disk
python3 e2e/run_mirror_catalog.py --cgroup-parent "$parent" "$@"
