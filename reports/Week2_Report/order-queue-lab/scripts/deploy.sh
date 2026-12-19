#!/usr/bin/env bash
# Usage: STACK=orders-core TEMPLATE=template-core.yaml ./scripts/deploy.sh [Param=Value ...]
#        STACK=orders-app  TEMPLATE=template.yaml      ./scripts/deploy.sh AlertEmail=you@student.hcmute.edu.vn
set -euo pipefail
cd "$(dirname "$0")/.."
STACK="${STACK:-orders-core}"; TEMPLATE="${TEMPLATE:-template-core.yaml}"
OWNER="${OWNER:-24110049}"; PROJECT="${PROJECT:-order-queue-lab}"
BUCKET="${ARTIFACT_BUCKET:-$(aws cloudformation describe-stacks --stack-name orders-foundation --query 'Stacks[0].Outputs[?OutputKey==`ArtifactBucketName`].OutputValue' --output text)}"
mkdir -p build
aws cloudformation package --template-file "$TEMPLATE" --s3-bucket "$BUCKET" --s3-prefix "$STACK" --output-template-file "build/packaged-$STACK.yaml"
aws cloudformation deploy --template-file "build/packaged-$STACK.yaml" --stack-name "$STACK" \
  --capabilities CAPABILITY_IAM CAPABILITY_AUTO_EXPAND \
  --parameter-overrides ProjectTag="$PROJECT" OwnerTag="$OWNER" "$@" \
  --tags Project="$PROJECT" Owner="$OWNER"
aws cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].Outputs' --output table
