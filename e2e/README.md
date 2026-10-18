# e2e

End-to-end tests for Grapple. They build the real binary, point it at an
in-process fake gRPC server implementing `LoggingServiceV2/ListLogEntries`, and
assert both the request Grapple sends and the JSON it prints.

```sh
go test ./e2e
```

The fake does not evaluate Cloud Logging filter expressions. Tests assert the
filter string Grapple builds instead, which keeps the suite focused on Grapple's
behavior and avoids reimplementing server-side query semantics.

## Guarantees

Dependency bumps to `cloud.google.com/go/logging`, `gax-go/v2`, `grpc`,
`protobuf`, `cobra`, and `viper` cannot silently break request construction,
transport, typed `ErrorInfo` unwrapping, pagination, output formatting, flag
precedence, or the exit/stderr contract.

## Limits

- The fake compiles against the same `loggingpb` as the client, so a
  source-compatible wire change moves both sides in lockstep and can pass locally
  while breaking real GCP. Request-contract and field-level JSON assertions are
  the mitigation; live-GCP wire behavior is out of scope.
- Authentication is not exercised here. The endpoint override dials plaintext
  without credentials; ADC, gcloud, and token resolution are covered by
  `internal/auth`.
