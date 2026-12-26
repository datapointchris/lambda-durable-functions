#!/usr/bin/env bash
# Update a durable function's code and, optionally, make the alias point at it.
#
# A durable function must be invoked through a qualified ARN, so the trigger
# follows an alias and the alias points at an immutable version. Updating code
# alone leaves the trigger running the old version.
set -euo pipefail

FUNCTION_NAME="${FUNCTION_NAME:-}"
ALIAS_NAME="${ALIAS_NAME:-live}"
ARTIFACT="${ARTIFACT:-function.zip}"

usage() {
  cat <<'EOF'
Usage: deploy.sh <draft|release>

  draft    update $LATEST only. Invoke $LATEST directly to iterate; the
           trigger keeps running whatever the alias points at.
  release  publish a new version and move the alias onto it, so the
           trigger sees the change.

Terraform owns the real release path via publish = true and
source_code_hash. Direct deploys create drift that the next apply
reconciles, so use them for iteration only.

Environment: FUNCTION_NAME (required), ALIAS_NAME, ARTIFACT

Examples:
  FUNCTION_NAME=landing-zone-trigger scripts/deploy.sh draft
  FUNCTION_NAME=landing-zone-trigger scripts/deploy.sh release
EOF
}

require_function_name() {
  [[ -n "$FUNCTION_NAME" ]] || {
    echo "FUNCTION_NAME is not set: name the function to update" >&2
    exit 1
  }
}

require_artifact() {
  [[ -f "$ARTIFACT" ]] || {
    cat >&2 <<EOF
artifact not found: $ARTIFACT
deploy.sh uploads a Lambda zip from that path. Build function.zip with the
README's "Starting from scratch" steps, which end with:
  uv run python -m zipfile -c function.zip dist/lambda/*
or set ARTIFACT to a zip that already exists.
EOF
    exit 1
  }
}

# The one call that uploads the artifact. Each verb passes the flags that
# differ, so a flag every upload needs is added here once.
update_function_code() {
  aws lambda update-function-code \
    --function-name "$FUNCTION_NAME" \
    --zip-file "fileb://$ARTIFACT" \
    "$@"
}

case "${1:-}" in
  draft)
    require_function_name
    require_artifact
    update_function_code --query 'LastModified' --output text
    ;;
  release)
    require_function_name
    require_artifact
    version="$(update_function_code --publish --query Version --output text)"
    aws lambda update-alias \
      --function-name "$FUNCTION_NAME" \
      --name "$ALIAS_NAME" \
      --function-version "$version" \
      --query 'AliasArn' --output text
    echo "$ALIAS_NAME -> version $version"
    ;;
  -h | --help)
    usage
    ;;
  *)
    [[ -z "${1:-}" ]] || echo "unknown command: '$1'" >&2
    usage
    exit 1
    ;;
esac
