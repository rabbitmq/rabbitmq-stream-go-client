# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### Enhancements
- Add `StreamOptions.SetInitialOffset` to set the `stream-initial-offset` argument
  when declaring a stream (requires RabbitMQ 4.4.0 or more).

### Bug Fixes
- Close super stream confirmation and partition-event channels independently, finish confirmation registration after producer teardown, and reject reliable consumer replacements and new callback admissions after terminal Close.
- Closing a reliable producer, consumer, or super stream producer while it is reconnecting now returns nil and stops the reconnection, instead of returning `AlreadyClosed` and reopening the entity; repeated Close calls return nil. Super stream producer Close closes every partition and rejects later partition reconnections. It no longer closes the confirmation and partition close channels after a two-second timer: they are closed once every pending notification has been delivered, so no notification is lost or sent on a closed channel. Readers must drain these channels until they are closed.
- Synchronize publisher confirmation channel registration, delivery and closure
  using the same mutex. Repeated registration returns the same channel, preserving
  pending confirmations; registration after shutdown returns a closed channel.
- Return an error instead of panicking when `ByteCapacity.From` gets a value
  shorter than two characters, such as `"1"`.

## [[1.9.0](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.9.0)]

## 1.9.0 - 2026-10-19
- [Release 1.9.0](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.9.0)

### Enhancements
- Keep early close notifications and make lifecycle shutdown race-safe by @djgilcrease in [#522](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/522)
- Remove perf_test from Pivotal Docker Hub by @Gsantomaggio in [#525](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/525)
- Use a fresh client for each bootstrap seed by @djgilcrease in [#529](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/529)
- Return RPC write errors immediately and discard abandoned responses without closing their channels by @djgilcrease in [#527](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/527)
- Add configurable `BackOffConfiguration` to reliable entities by @Gsantomaggio in [#538](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/538)
- Add a `Dockerfile` for the `examples/reliable` client and make its parameters (connection settings, stream names, super stream/partitions, load/concurrency) configurable via environment variables.

### Bug Fixes
- Infer the TLS server name from the connection host by @djgilcrease in [#528](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/528)
- Return `StreamMetadataFailure` when a `StreamMetaData` leader retry fails by @djgilcrease in [#531](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/531)

### Documentation
- Add scripts to test `reliable_client.go` by @Gsantomaggio in [#533](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/533)

### Dependency Updates
- Bump golang.org/x/text from 0.40.0 to 0.41.0 by @dependabot[bot] in [#516](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/516)
- Bump github.com/klauspost/compress from 1.19.1 to 1.20.0 by @dependabot[bot] in [#520](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/520)
- Bump go.opentelemetry.io/otel/metric from 1.44.0 to 1.46.0 by @dependabot[bot] in [#518](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/518)
- Bump go.opentelemetry.io/otel/sdk from 1.43.0 to 1.45.0 in `/examples/metrics` by @dependabot[bot] in [#536](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/536)

### New Contributors
- @djgilcrease made their first contribution in [#522](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/522)

## [[1.8.3](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.3)]

## 1.8.3 - 2026-07-23
- [Release 1.8.3](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.3)

### Bug Fixes
- Fix multi uris parameters by @Gsantomaggio in [#512](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/512)

### Dependency Updates
- Bump github.com/klauspost/compress from 1.19.0 to 1.19.1 by @Gsantomaggio in [e56918b](https://github.com/rabbitmq/rabbitmq-stream-go-client/commit/e56918b)

## [[1.8.2](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.2)]

## 1.8.2 - 2026-07-20
- [Release 1.8.2](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.2)

### Enhancements
- Remove redundant test for golang 1.25 by @Gsantomaggio in [#498](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/498)
- Negotiate heartbeat during the TUNE handshake (min(requested, broker)) by @mvanhorn in [#503](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/503)

### Bug Fixes
- Respect the configured `RequestedMaxFrameSize` by negotiating it with the broker during the `TUNE` handshake by @gurkanguray in [#499](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/499)
- Account for the publish-frame overhead so the producer never sends a frame larger than the negotiated max frame size; sub-entry batches are split across frames at entry boundaries using their exact compressed sizes by @gurkanguray in [#505](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/505)

### Dependency Updates
- Bump go.opentelemetry.io/otel/metric from 1.43.0 to 1.44.0 by @dependabot[bot] in [#500](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/500)
- Bump golang.org/x/text from 0.37.0 to 0.38.0 by @dependabot[bot] in [#506](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/506)
- Bump golang.org/x/text from 0.38.0 to 0.40.0 by @dependabot[bot] in [#510](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/510)
- Bump github.com/klauspost/compress from 1.18.6 to 1.19.0 by @dependabot[bot] in [#508](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/508)

## [[1.8.1](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.1)]

## 1.8.1 - 2026-05-18
- [Release 1.8.1](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.1)

### Bug Fixes
- fix(ha): fix mutex stall, data race consumer in ReliablConsumer by @Gsantomaggio in [#496](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/496)

### Dependency Updates
- Bump github.com/klauspost/compress from 1.18.5 to 1.18.6 by @dependabot[bot] in [#495](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/495)
- Bump golang.org/x/text from 0.36.0 to 0.37.0 by @dependabot[bot] in [#497](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/497)

### Other Changes
- fix typos in README, code comments and functions by @alexandear in [#493](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/493)

## [[1.8.0](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.0)]

## 1.8.0 - 2026-04-20
- [Release 1.8.0](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.8.0)

### Breaking Changes
- Remove golang compatibility 1.24 by @Gsantomaggio in [#483](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/483)

### Enhancements
- Add `.github/release.yml` for release changelog by @Gsantomaggio in [#477](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/477)
- Update perftest to 1.26 by @Gsantomaggio in [#484](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/484)
- Correct multiple bugs and code quality issues in Coordinator by @Gsantomaggio in [#485](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/485)
- Correct bugs and code quality issues in `client.go` and `socket.go` by @Gsantomaggio in [#486](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/486)
- Add colors to perfTest by @Gsantomaggio in [#489](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/489)
- Add loadbalancer options by @Gsantomaggio in [#490](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/490)

### Bug Fixes
- Prevent panic on send to closed `chunkForConsumer` channel by @bithckr in [#481](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/481)

### Dependency Updates
- Bump github.com/klauspost/compress from 1.18.4 to 1.18.5 by @dependabot[bot] in [#479](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/479)
- Bump go.opentelemetry.io/otel from 1.41.0 to 1.42.0 by @dependabot[bot] in [#472](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/472)
- Bump golang.org/x/text from 0.34.0 to 0.35.0 by @dependabot[bot] in [#475](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/475)
- Bump go.opentelemetry.io/otel from 1.42.0 to 1.43.0 by @dependabot[bot] in [#487](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/487)
- Bump go.opentelemetry.io/otel/sdk from 1.40.0 to 1.43.0 in `/examples/metrics` by @dependabot[bot] in [#491](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/491)
- Bump golang.org/x/text from 0.35.0 to 0.36.0 by @dependabot[bot] in [#492](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/492)

## [[1.7.1](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.7.1)]

## 1.7.1 - 2026-03-17
- [Release 1.7.1](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.7.1)

### Enhancements
- Add IClient interface by @Gsantomaggio in [#470](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/470)
- Add IEntity interface for Producer and Consumer struct by @Gsantomaggio in [#471](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/471)
- Improve send by @Gsantomaggio in [#476](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/476)

### Dependency Updates
- Bump go.opentelemetry.io/otel/metric from 1.40.0 to 1.41.0 by @dependabot[bot] in [#468](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/468)

### Bug Fix
- Fix data race on Producer.closeHandler between close() and NotifyClose() by @Gsantomaggio in [#474](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/474)

## [[1.7.0](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.7.0)]

## 1.7.0 - 2026-02-16
- [Release 1.7.0](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.7.0)

### Enhancements
- Add OpenTelemetry metrics instrumentation by @Zerpet in [#461](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/461)

### Dependency Updates
- Bump github.com/klauspost/compress from 1.18.2 to 1.18.3 by @dependabot[bot] in [#460](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/460)
- Bump go.opentelemetry.io/otel from 1.39.0 to 1.40.0 by @dependabot[bot] in [#463](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/463)
- Bump golang.org/x/text from 0.33.0 to 0.34.0 by @dependabot[bot] in [#465](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/465)
- Bump github.com/klauspost/compress from 1.18.3 to 1.18.4 by @dependabot[bot] in [#466](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/466)

## [[1.6.3](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.6.3)]

## 1.6.3 - 2026-01-14
- [Release 1.6.3](https://github.com/rabbitmq/rabbitmq-stream-go-client/releases/tag/v1.6.3)

### Fix
- Fix super stream reconnection by @Gsantomaggio in [#456](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/456)
- Fix Load Balancer configuration drops connections by @Gsantomaggio in [#456](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/456)

### Dependency Updates
- Bump golang.org/x/text from 0.31.0 to 0.33.0 by @dependabot[bot] in [#457](https://github.com/rabbitmq/rabbitmq-stream-go-client/pull/457)
