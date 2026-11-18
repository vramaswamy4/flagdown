PROTO_DIR := proto
PROTO_SRC := $(wildcard $(PROTO_DIR)/*.proto)
GO_OUT := .

.PHONY: generate-proto
generate-proto:
	protoc \
		--proto_path=$(PROTO_DIR) \
		--go_out=$(GO_OUT) \
		--go-grpc_out=$(GO_OUT) \
		$(PROTO_SRC)
# Kill the trip service mid-ride and check the ride still completes, exactly
# once. Needs `tilt up` running (it uses the port-forwards and kubectl).
.PHONY: chaos
chaos:
	go run ./tools/chaos

# Drive a fleet of simulated drivers through the gateway. Needs `tilt up`.
# Pass flags with ARGS, e.g. make simulate ARGS="-drivers 50 -accept 1".
.PHONY: simulate
simulate:
	go run ./tools/simulator $(ARGS)
