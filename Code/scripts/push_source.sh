#!/usr/bin/env bash
# Zip the repo and upload it as the pipeline source -> triggers the pipeline (poll ~1 min).
set -euo pipefail
cd "$(dirname "$0")/.."
BUCKET="${SOURCE_BUCKET:-$(aws cloudformation describe-stacks --stack-name orders-pipeline --query 'Stacks[0].Outputs[?OutputKey==`SourceBucketName`].OutputValue' --output text)}"
rm -f /tmp/source.zip
zip -qr /tmp/source.zip . -x 'results/*' 'build/*' '.git/*' '*__pycache__*' '.pytest_cache/*'
aws s3 cp /tmp/source.zip "s3://$BUCKET/source.zip"
echo "uploaded - open CodePipeline console to watch the run"
