// Outside mftiko on purpose: the compiler then refuses mftiko's internal packages, as it does for any trader.
module example.com/binance-sbe

go 1.26.0

// Moved to a repository of its own, this module names an mftiko release here instead.
replace github.com/BullionBear/mftiko => ../../..

require (
	github.com/BullionBear/mftiko v0.0.0
	github.com/coder/websocket v1.8.15
	github.com/rs/zerolog v1.35.1
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/antithesishq/antithesis-sdk-go v0.8.0-default-no-op // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/mattn/go-colorable v0.1.14 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/minio/highwayhash v1.0.4 // indirect
	github.com/nats-io/jwt/v2 v2.8.2 // indirect
	github.com/nats-io/nats-server/v2 v2.15.0 // indirect
	github.com/nats-io/nats.go v1.54.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/time v0.16.0 // indirect
)

tool github.com/BullionBear/mftiko/cmd/mftiko-conformance
