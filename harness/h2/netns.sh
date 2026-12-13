#!/bin/bash
# Idempotent network namespace + netem setup/teardown for up to 4 DiLi servers.
# Topology: bridge dili-br (10.10.0.254/24) in root netns + veth pairs dili-v{i} <-> dili-eth0 in dili-s{i}.
# Usage:
#   netns.sh setup [netem.conf]
#   netns.sh teardown
#   netns.sh status
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"

load_params() {
  local cfg="${1:-$HERE/netem.conf}"
  num_servers=2
  rtt_ms=0
  jitter_ms=0
  loss_pct=0
  if [ -f "$cfg" ]; then
    while IFS='=' read -r k v; do
      k=$(echo "$k" | sed 's/#.*//; s/[[:space:]]//g')
      v=$(echo "${v:-}" | sed 's/#.*//; s/[[:space:]]//g')
      [ -z "$k" ] && continue
      case "$k" in
        num_servers) num_servers="$v" ;;
        rtt_ms)      rtt_ms="$v" ;;
        jitter_ms)   jitter_ms="$v" ;;
        loss_pct)    loss_pct="$v" ;;
      esac
    done < "$cfg"
  fi
  num_servers="${NUM_SERVERS:-$num_servers}"
  rtt_ms="${RTT_MS:-$rtt_ms}"
  jitter_ms="${JITTER_MS:-$jitter_ms}"
  loss_pct="${LOSS_PCT:-$loss_pct}"
  if [ "$num_servers" -lt 1 ] || [ "$num_servers" -gt 4 ]; then
    echo "Error: num_servers must be 1..4 (got $num_servers)" >&2
    exit 1
  fi
}

do_setup() {
  load_params "${1:-$HERE/netem.conf}"
  local half_rtt half_jitter
  half_rtt=$(awk -v r="$rtt_ms" 'BEGIN { printf "%.3f", r / 2.0 }')
  half_jitter=$(awk -v j="$jitter_ms" 'BEGIN { printf "%.3f", j / 2.0 }')

  if ! ip link show dili-br >/dev/null 2>&1; then
    ip link add dili-br type bridge
    ip addr add 10.10.0.254/24 dev dili-br
    ip link set dili-br up
  else
    ip link set dili-br up
  fi

  local i
  for ((i = 0; i < num_servers; i++)); do
    local ns="dili-s$i"
    local veth="dili-v$i"
    local ip_addr="10.10.0.$((10 + i))/24"

    if ! ip netns list | awk '{print $1}' | grep -qx "$ns"; then
      ip netns add "$ns"
    fi
    ip netns exec "$ns" ip link set lo up

    if ! ip link show "$veth" >/dev/null 2>&1; then
      ip link add "$veth" type veth peer name dili-eth0 netns "$ns"
      ip link set "$veth" master dili-br
      ip link set "$veth" up
    else
      ip link set "$veth" master dili-br
      ip link set "$veth" up
    fi

    # Disable GSO/TSO/GRO so netem loss applies per MTU packet
    ethtool -K "$veth" gso off tso off gro off >/dev/null 2>&1 || true
    ip netns exec "$ns" ethtool -K dili-eth0 gso off tso off gro off >/dev/null 2>&1 || true

    ip netns exec "$ns" ip addr replace "$ip_addr" dev dili-eth0
    ip netns exec "$ns" ip link set dili-eth0 up

    local netem_args=("limit" "50000")
    if awk -v d="$half_rtt" -v j="$half_jitter" 'BEGIN { exit !(d > 0 || j > 0) }'; then
      if awk -v j="$half_jitter" 'BEGIN { exit !(j > 0) }'; then
        netem_args+=("delay" "${half_rtt}ms" "${half_jitter}ms")
      else
        netem_args+=("delay" "${half_rtt}ms")
      fi
    else
      netem_args+=("delay" "0ms")
    fi
    if awk -v l="$loss_pct" 'BEGIN { exit !(l > 0) }'; then
      netem_args+=("loss" "${loss_pct}%")
    fi

    ip netns exec "$ns" tc qdisc replace dev dili-eth0 root netem "${netem_args[@]}"
  done
  echo "netns setup complete: num_servers=$num_servers rtt_ms=$rtt_ms (egress=${half_rtt}ms) jitter_ms=$jitter_ms loss_pct=$loss_pct%"
}

do_teardown() {
  local i pids
  for i in 0 1 2 3; do
    local ns="dili-s$i"
    if ip netns list | awk '{print $1}' | grep -qx "$ns"; then
      pids=$(ip netns pids "$ns" 2>/dev/null || true)
      if [ -n "$pids" ]; then
        echo "Refusing teardown: processes still running in $ns (pids: $(echo "$pids" | tr '\n' ' ')). Stop servers/clients first." >&2
        exit 1
      fi
      ip netns exec "$ns" tc qdisc del dev dili-eth0 root 2>/dev/null || true
    fi
  done

  for i in 0 1 2 3; do
    ip link del "dili-v$i" 2>/dev/null || true
    if ip netns list | awk '{print $1}' | grep -qx "dili-s$i"; then
      ip netns del "dili-s$i" 2>/dev/null || true
    fi
  done
  ip link del dili-br 2>/dev/null || true
  echo "netns teardown complete"
}

do_status() {
  echo "=== namespaces ==="
  ip netns list | grep '^dili-' || echo "(none)"
  echo "=== bridge & veth ==="
  ip -br link show | grep '^dili-' || echo "(none)"
  local i
  for i in 0 1 2 3; do
    if ip netns list | awk '{print $1}' | grep -qx "dili-s$i"; then
      echo "=== dili-s$i qdisc ==="
      ip netns exec "dili-s$i" tc -s qdisc show dev dili-eth0
    fi
  done
}

case "${1:-}" in
  setup)    shift; do_setup "$@" ;;
  teardown) do_teardown ;;
  status)   do_status ;;
  *)
    echo "Usage: $0 {setup [netem.conf]|teardown|status}" >&2
    exit 1
    ;;
esac
