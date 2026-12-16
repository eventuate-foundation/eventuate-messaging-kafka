#! /bin/bash -e

BRANCH=$(git rev-parse --abbrev-ref HEAD)

if [[  $BRANCH == "master" ]] ; then
  TARGET_TAG=$(sed -e '/^version=/!d' -e 's/version=//' -e 's/-SNAPSHOT/.BUILD-SNAPSHOT/' < gradle.properties)
elif [[  $BRANCH =~ RELEASE$ ]] ; then
  TARGET_TAG=$BRANCH
elif [[  $BRANCH =~ M[0-9]+$ ]] ; then
  TARGET_TAG=$BRANCH
elif [[  $BRANCH =~ RC[0-9]+$ ]] ; then
  TARGET_TAG=$BRANCH
else
  TARGET_TAG=${BRANCH}-${CIRCLE_BUILD_NUM?}
fi

# shellcheck disable=SC1091
. ./set-multi-arch-image-env-vars.sh

echo "${DOCKER_PASSWORD?}" | docker login -u "${DOCKER_USER_ID?}" --password-stdin

retag() {
  BASE=$1
  IMAGE=${BASE}:${MULTI_ARCH_TAG?}
  TARGET_IMAGE=$BASE:$TARGET_TAG

  echo Retagging "$IMAGE" "$TARGET_IMAGE"

  docker buildx imagetools create -t "${TARGET_IMAGE}" "${IMAGE}"
}

retag "eventuateio/eventuate-kafka"
