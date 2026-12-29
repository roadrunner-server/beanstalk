# Changelog

## [6.0.3](https://github.com/roadrunner-server/beanstalk/compare/v6.0.2...v6.0.3) (2026-12-29)


### Miscellaneous Chores

* **release:** prepare v6.0.3 release ([f10effd](https://github.com/roadrunner-server/beanstalk/commit/f10effd9aa18fb81c04b2d2f1fd7b9e556f80d18))

## 6.0.2 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate Beanstalk job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #255](https://github.com/roadrunner-server/beanstalk/pull/255) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job metadata JSON encoding to `encoding/json/v2`. Empty headers encode as `{}` and invalid UTF-8 strings return an error. See [PR #242](https://github.com/roadrunner-server/beanstalk/pull/242).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, `go.opentelemetry.io/auto/sdk` to `v1.2.2`, `go.yaml.in/yaml/v3` to `v3.0.6`, `golang.org/x/sys` to `v0.50.0`, `google.golang.org/genproto` to `v0.0.0-20261130183617-828f6ef09496`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`.
