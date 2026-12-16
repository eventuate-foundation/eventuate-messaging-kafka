# shellcheck shell=bash
export MULTI_ARCH_TAG=test-build-${CIRCLE_SHA1?}
export KAFKA_MULTI_ARCH_IMAGE=eventuateio/eventuate-kafka:$MULTI_ARCH_TAG
