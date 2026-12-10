#!/bin/bash
# Prints what week 1 depends on. Safe to run any time.
set -u
echo "host $(hostname) $(uname -m) cores=$(nproc)"; free -g | sed -n 2p
df -h "$HOME" | tail -1
nvidia-smi --query-gpu=name,driver_version,memory.used,memory.total,utilization.gpu --format=csv,noheader
nvidia-smi --query-compute-apps=pid,process_name,used_memory --format=csv,noheader
nvcc --version 2>/dev/null | tail -1
head -2 /etc/os-release
for t in gcc g++ clang cmake ninja ccache git python3 uv java mvn docker podman apptainer conda; do
  printf '%-9s %s\n' "$t" "$(command -v $t >/dev/null && ($t --version 2>&1 | head -1) || echo missing)"; done
sudo -n true 2>/dev/null && echo "sudo: yes" || echo "sudo: no"
uptime
