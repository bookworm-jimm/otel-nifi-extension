# Changelog

## 1.4.1

For Apache NiFi 1.22.0. Changes from [#1](https://github.com/bookworm-jimm/otel-nifi-extension/pull/1).

### Fixed

- Spans of processors listed in `otel.instrumentation.nifi.use-links-processors` were lost. They are now exported,
  with links to the spans of the flow files they came from.
- After a session with two or more flow files, a flow file span could stay active on the NiFi thread, and later work on
  that thread (for example a `ListenHTTP` request) was recorded in the wrong trace.
- README: the default of `otel.instrumentation.nifi.external-propagation-thread-prefixes` is `ListenHTTP`.

### Changed

- Built with and tested against OpenTelemetry Java agent 2.34.0 (before: 2.15.0) and SDK 1.68.0 (before: 1.49.0).
- Options are read through the agent's declarative configuration API, because current agents no longer have the old
  one. The system properties and environment variables keep their names.
- Building the extension now uses Java 25 and Gradle 9.9.4. The JAR itself still contains Java 8 bytecode.

### Added

- Options can also be set in a declarative configuration file, under `instrumentation/development: java: nifi:`.
- The option values in use are written to the log at startup.
- Local test stack (`docker/compose.yml`): NiFi with the agent and this extension, an S3-compatible object store,
  Grafana Alloy, Tempo and Grafana. `scripts/nifi-flows` creates test flows and sends data to them.
- Docker-based integration tests (`./gradlew integrationTest`) and unit tests.
- GitHub Actions: build and Trivy scan for pushes to `main` and `develop` and for pull requests, and a manual release
  workflow.

### Known issues

- The JAR bundles Jackson 2.15.2 (through the NiFi 1.22.0 dependencies), for which Trivy reports 7 HIGH
  vulnerabilities.
