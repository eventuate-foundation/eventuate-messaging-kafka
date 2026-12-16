#! /bin/bash

set -e

# Builds the eventuate-kafka image that docker-compose.yml uses by default, eventuate-kafka:local-build, and then runs the tests against it.
# With --multi-arch, it tests the multi-arch image that the build-multi-arch-images job pushed instead:
# set-multi-arch-image-env-vars.sh sets KAFKA_MULTI_ARCH_IMAGE, which docker-compose.yml and the Testcontainers tests use.
# Usage: build-and-test-all.sh [--multi-arch]

if [ "$1" = "--multi-arch" ] ; then
  # shellcheck disable=SC1091
  . ./set-multi-arch-image-env-vars.sh
else
  docker build -t eventuate-kafka:local-build kafka
fi

export EVENTUATE_EVENT_TRACKER_ITERATIONS=120

./gradlew testClasses

./gradlew composeDown
./gradlew composeUp

# shellcheck disable=SC2086
./gradlew $GRADLE_OPTIONS build $GRADLE_TASK_OPTIONS

./gradlew composeDown
