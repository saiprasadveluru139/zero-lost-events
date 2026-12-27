#!/bin/sh
# Component entrypoint: run the component's runnable jar.
# The build stage copies every jar the Maven build produced into /app;
# this script picks the largest jar that is not a sources/javadoc/original
# artifact and runs it. All configuration arrives via environment
# variables (see docker-compose.yml and .env.example).
set -eu
cd /app
APPLICATION_JAR=""
for candidate in *.jar; do
  case "$candidate" in
    original-*|*-sources.jar|*-javadoc.jar) continue ;;
  esac
  if [ -z "$APPLICATION_JAR" ] || [ "$(stat -c%s "$candidate")" -gt "$(stat -c%s "$APPLICATION_JAR")" ]; then
    APPLICATION_JAR="$candidate"
  fi
done
if [ -z "$APPLICATION_JAR" ]; then
  echo "error: no runnable jar found in /app" >&2
  exit 1
fi
echo "starting component jar: $APPLICATION_JAR"
# The core jar is a plain library jar (no Main-Class manifest, JDK-only
# dependencies), so run the demo main class off the classpath.
exec java ${JAVA_OPTIONS:-} -cp "$APPLICATION_JAR" clustercoordinator.demo.CoordinatorDemoApplication
