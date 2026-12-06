# Coordinated prerelease

During development, the workspace pins the kernel by Git commit and uses
local path dependencies between runtime crates. The published
`0.0.2-alpha.1` crates lack APIs used by this checkout. Add matching registry
requirements when preparing a coordinated release.

## Prepare `0.0.2-alpha.2`

1. Confirm the version is unused for `rafter` and all four runtime crates.
2. Bump the kernel version and update its `Cargo.lock` and `zrail.lock`.
   Make the fixed kernel revision available on GitHub before changing the
   runtime's dependency. Cargo checks that the pinned Git revision declares
   the requested version.
3. Bump the runtime crates and add matching exact registry requirements
   to their path dependencies. Update the kernel Git pin and add the exact
   registry requirement for that revision. Refresh `Cargo.lock`,
   `zrail.toml`, and `zrail.lock`.
4. Run the repository checks on both candidate revisions with Rust 1.88.

## Verify and publish

For each crate, run `cargo +1.88.0 package --locked -p <crate>` before
publishing. Wait for dependencies to appear in the registry before verifying
the next crate. Use this dependency order.

1. `rafter`
2. `rafter-crc32` and `rafter-runtime-api`
3. `rafter-storage`
4. `rafter-runtime`

Check each downloaded archive against the checksum of the qualified package.
In a clean consumer, pin `rafter-runtime = "=0.0.2-alpha.2"` without checkout
patches. Confirm the lockfile selects registry sources for all five crates,
build the consumer with Rust 1.88, and run the packaged persistent example
through a fresh start and restart.
