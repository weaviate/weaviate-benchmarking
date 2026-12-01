#!/bin/bash

set -eou pipefail

# The image is built once per architecture, each on a runner of that
# architecture, so nothing is compiled under QEMU emulation:
#
#   push_docker.sh build     build the image for the architecture of this
#                            machine, push it by digest only (no tag) and
#                            record the digest in $DIGEST_DIR/<arch>
#   push_docker.sh           combine the recorded digests into one multi-arch
#                            manifest and push it under the final tags

DOCKER_REPO="semitechnologies/weaviate-benchmarker"
PLATFORMS=(amd64 arm64)
DIGEST_DIR="${DIGEST_DIR:-${RUNNER_TEMP:-.}/digests}"

function main() {
  case "${1:-manifest}" in
    build) build_and_push_digest ;;
    manifest) create_and_push_manifest ;;
    *)
      echo "usage: $0 [build|manifest]" >&2
      exit 1
      ;;
  esac
}

function build_and_push_digest() {
  local arch metadata digest
  arch="$(docker version --format '{{.Server.Arch}}')"
  metadata="$(mktemp)"

  # Pushing by digest needs the docker-container driver.
  docker buildx create --use

  echo "Build & push linux/$arch by digest"
  docker buildx build --platform="linux/$arch" \
    --output "type=image,name=$DOCKER_REPO,push-by-digest=true,name-canonical=true,push=true" \
    --metadata-file "$metadata" \
    ./benchmarker

  digest="$(jq -r '."containerimage.digest"' "$metadata")"
  if [[ "$digest" != sha256:* ]]; then
    echo "no image digest found in the build metadata" >&2
    exit 1
  fi

  mkdir -p "$DIGEST_DIR"
  echo "$digest" > "$DIGEST_DIR/$arch"
  echo "linux/$arch pushed as $DOCKER_REPO@$digest"
}

function create_and_push_manifest() {
  echo "git ref type is \"$GITHUB_REF_TYPE\""
  echo "git ref name is \"$GITHUB_REF_NAME\""

  if [ -z "$GITHUB_REF_NAME" ]; then
    return
  fi

  local branch_name tags=() sources=() arch
  branch_name="$(echo -n "$GITHUB_REF_NAME" | sed 's/\//-/g')"

  if [ "$GITHUB_REF_TYPE" == "tag" ]; then
    tags=("$DOCKER_REPO:$branch_name" "$DOCKER_REPO:latest")
  elif [ "$GITHUB_REF_TYPE" == "branch" ]; then
    tags=("$DOCKER_REPO:$branch_name")
  else
    return
  fi

  # Never publish a tag that is missing one of the architectures.
  for arch in "${PLATFORMS[@]}"; do
    if [ ! -s "$DIGEST_DIR/$arch" ]; then
      echo "missing image digest for linux/$arch in $DIGEST_DIR" >&2
      exit 1
    fi
    sources+=("$DOCKER_REPO@$(cat "$DIGEST_DIR/$arch")")
  done

  echo "Tag & Push ${tags[*]}"
  docker buildx imagetools create "${tags[@]/#/--tag=}" "${sources[@]}"
  docker buildx imagetools inspect "${tags[0]}"
}

main "$@"
