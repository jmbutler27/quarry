#!/bin/bash
# Tests the Linux builds of the binding and of the Lambda hosts' `bootstrap` for one
# architecture in Lambda's own images of Amazon Linux 2023, which has glibc 2.34. Needs
# Docker.
# Usage: check-lambda.sh <x64|arm64>
set -euo pipefail

package=$(realpath "$(dirname "$0")/..")
images=public.ecr.aws/lambda

case "${1:-}" in
   x64) platform=linux/amd64 bootstrap=lambda/bootstrap ;;
   arm64) platform=linux/arm64 bootstrap=lambda/arm64/bootstrap ;;
   *) echo "Usage: check-lambda.sh <x64|arm64>" >&2; exit 2 ;;
esac

docker run --rm --platform "$platform" -v "$package:/package:ro" -w /package --entrypoint bash \
   "$images/nodejs:22" -c 'node --test test/*.test.js'

# The emulator in the image sends one event, which asks for nothing. The host refuses it, so
# the answer shows that the program starts and serves, and needs no bucket.
docker run --rm --platform "$platform" -v "$package/$bootstrap:/var/runtime/bootstrap:ro" \
   -e DURABLE_BUCKET=none -e ONE_BUCKET=true -e WARM_AFTER_MS=0 -e WARM_SERVING=false \
   -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID=none -e AWS_SECRET_ACCESS_KEY=none \
   --entrypoint bash "$images/provided:al2023" -c '
   set -eu
   /lambda-entrypoint.sh none &
   answer=$(curl --silent --retry 20 --retry-connrefused --retry-delay 1 --data "{}" \
      http://127.0.0.1:8080/2015-03-31/functions/function/invocations)
   echo "$answer"
   [[ "$answer" == *"a query event needs a request"* ]]
'
