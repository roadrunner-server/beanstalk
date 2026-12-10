# Changelog

## [6.0.2](https://github.com/roadrunner-server/beanstalk/compare/v6.0.1...v6.0.2) (2026-12-10)


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#255](https://github.com/roadrunner-server/beanstalk/issues/255)) ([ab4274b](https://github.com/roadrunner-server/beanstalk/commit/ab4274bb86ce7af519aae60d1b68b67540cfb99f))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job metadata JSON encoding to `encoding/json/v2`. Empty headers encode as `{}` and invalid UTF-8 strings return an error. See [PR #242](https://github.com/roadrunner-server/beanstalk/pull/242).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, `go.opentelemetry.io/auto/sdk` to `v1.2.2`, `go.yaml.in/yaml/v3` to `v3.0.6`, `golang.org/x/sys` to `v0.50.0`, `google.golang.org/genproto` to `v0.0.0-20261130183617-828f6ef09496`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`.
