.PHONY: all fmt fmt-check check lint test ci bench doc clean update package publish

all: fmt lint test

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all --check

check:
	cargo check --locked --all-targets --all-features

lint:
	cargo clippy --locked --all-targets --all-features -- -D warnings

test:
	cargo test --locked

ci: fmt-check check lint test

bench:
	cargo run --release --locked --example query_operators

doc:
	cargo doc --locked --no-deps

clean:
	cargo clean

update:
	cargo update

package:
	cargo package --locked

publish:
	cargo publish --locked
