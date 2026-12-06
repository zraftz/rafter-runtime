# Coordinated prerelease

Development pins the kernel's Git revision. Cargo strips the Git location from
a packaged dependency and uses its registry version. The existing
`0.0.2-alpha.1` registry artifacts precede the current fixes and are already
published. Treat package inspection at those versions as a manifest check.

For the next release candidate, use `0.0.2-alpha.2` across the kernel and the
four runtime crates, subject to checking that the version is still unused.
Update the runtime's Git pin, matching exact registry requirement, internal
versioned path requirements, and lockfiles together. Qualify the candidate
against the actual kernel archive before publishing the downstream crates.

Publish in dependency order:

1. `rafter`
2. `rafter-crc32` and `rafter-runtime-api`
3. `rafter-storage`
4. `rafter-runtime`

Verify downloaded archives in a clean consumer with registry resolution and
no checkout patches. Compare the kernel and runtime archive checksums with
the qualified candidate and exercise the persistent example. A Git workspace
check exercises a different dependency source.
