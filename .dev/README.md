# Run Kafbat UI locally

This guide starts three Kafka brokers in Docker and runs Kafbat UI from source with Gradle.

## Prerequisites

- Docker (Rancher Desktop is supported)
- On Apple Silicon (ARM64), enable Rosetta/x86_64 emulation in Rancher Desktop to run the AMD64 image used by the Active Directory integration tests: `nowsci/samba-domain:latest`.
- JDK 25

## 1. Start Kafka

If the previous single broker is still running on port `9092`, stop it:

```bash
docker compose -f .dev/dev.yaml stop kafka0
```

Then start the three brokers:

```bash
docker compose -f .dev/dev-3-brokers.yaml up -d
docker compose -f .dev/dev-3-brokers.yaml ps
```

The brokers are available from the host at `localhost:9092`, `localhost:9093`, and `localhost:9094`.
The [kafbat-local.yml](../kafbat-local.yml) file configures Kafbat UI to connect to `localhost:9092`.

## 2. Start Kafbat UI

From the repository root:

```bash
export JAVA_HOME="$(brew --prefix openjdk@25)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
export JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStore=$HOME/.gradle/certs/zscaler-cacerts -Djavax.net.ssl.trustStorePassword=changeit"
export SPRING_CONFIG_ADDITIONAL_LOCATION="file:$PWD/kafbat-local.yml"
export DYNAMIC_CONFIG_ENABLED=true

./gradlew :api:bootRun -Pinclude-frontend=true
```

`JAVA_TOOL_OPTIONS` configures the Zscaler truststore used by Gradle. Remove this line if you do not need it.

Open [http://localhost:8080](http://localhost:8080). Kafbat UI connects to the `local` cluster.

## Stop

Stop Kafbat UI with `Ctrl+C`, then stop the brokers:

```bash
docker compose -f .dev/dev-3-brokers.yaml down
```
