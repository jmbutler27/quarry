#!/bin/bash
# Starts a Linux build of quarry-server in a container of Amazon Linux 2023, which has glibc
# 2.34, with an empty local store, and asks it whether it is ready. Needs Docker.
# Usage: check-binary.sh <binary> [image]
set -euo pipefail

binary=$(realpath "$1")
image=${2:-public.ecr.aws/amazonlinux/amazonlinux:2023}

docker run --rm --platform linux/arm64 -v "$binary:/quarry-server:ro" "$image" bash -c '
   set -eu
   mkdir /store
   QUARRY_DIRECTORY=/store REPLICA_MB=1 DISK_CACHE_MB=1 DRAIN_DELAY_S=0 /quarry-server &
   for _ in $(seq 100); do
      if curl --silent --fail http://127.0.0.1:8080/readyz; then
         kill %1
         wait %1
         exit 0
      fi
      sleep 0.1
   done
   echo "the server was not ready in time" >&2
   exit 1
'
