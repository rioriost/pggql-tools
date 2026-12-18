#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Source from orchestrate-pod.sh. The control key stays on the loader.
setup_fault_driver() {
    local loader="$ADMIN_USER@$SRC_PUB_IP" target="$ADMIN_USER@$PG19_PUB_IP"
    local site=/etc/pggql-sim host key pub
    for host in "$loader" "$target"; do
        ssh "${SSH_OPTS[@]}" "$host" \
            "sudo install -d -m 0700 $site && sudo install -m 0755 ~/pggql-sim/production-simulation/scripts/{azure_fault.py,evidence.py,azure_metrics.py,activity.py,target_stats.py,roots.json} $site/ && sudo tee $site/deployment.json >/dev/null" < "$DEPLOY_RECEIPT"
    done
    key="$(ssh "${SSH_OPTS[@]}" "$target" 'cat /etc/ssh/ssh_host_ed25519_key.pub')"
    [[ "$key" == ssh-ed25519\ * ]] || die "Missing target host key"
    printf '%s %s\n' "$PG19_PRIV_IP" "$key" | ssh "${SSH_OPTS[@]}" "$loader" "sudo tee $site/known_hosts >/dev/null"
    pub="$(ssh "${SSH_OPTS[@]}" "$loader" "if ! sudo test -s $site/f3; then sudo ssh-keygen -q -t ed25519 -N '' -C pggql-f3 -f $site/f3; fi; sudo cat $site/f3.pub")"
    [[ "$pub" =~ ^ssh-ed25519\ [A-Za-z0-9+/=]+\ pggql-f3$ ]] || die "Invalid F3 key"
    printf 'restrict,from="%s",command="sudo -n %s/azure_fault.py --pg19" %s\n' "$SRC_PRIV_IP" "$site" "$pub" |
        ssh "${SSH_OPTS[@]}" "$target" 'umask 077; read -r rule; grep -Fqx "$rule" ~/.ssh/authorized_keys || printf "%s\n" "$rule" >> ~/.ssh/authorized_keys'
}
