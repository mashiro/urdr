# Local consistency checks

| Contract | Model and implementation mapping |
| --- | --- |
| Snapshot replay, cached reads and upcasting | [Snapshot](consistency/README.md), [Read and Conversion](consistency/read/README.md) |
| Expected versions, command identity and lost responses | [Decisions](commands/README.md) |
| Ownership transfer, interruption and history | [Handoff](handoff/README.md) |
| Delivery, grants, acknowledgement, shard order and restart | [Grants, Cursor and Checkpoint](subscriber/README.md) |
| Two fixed cells, transaction stamps, SQL replay and native tests | [Cells and Stamps](foundationdb/README.md) |

[Recorded model results](results.md) and [PostgreSQL regression tests](integration/README.md)
describe the cache and shard fixes. These are bounded safety checks. Stuttering
is allowed. Neither eventual progress nor native database isolation follows
from a successful model run.

## Run all models and portable Go comparisons

Use a POSIX shell with tar, shasum, Java 21 and Go 1.27.5. Run from the
repository root. Install Go using the repository's mise configuration or
put the Go binary directory on PATH. Set JAVA to an absolute Java executable
if java is unavailable. Download dependencies once before the offline run.

    go mod download
    export TLA_JAR="$(mktemp -d)/tla2tools.jar"
    curl -fL https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar -o "$TLA_JAR"
    printf '%s  %s\n' 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88 "$TLA_JAR" | shasum -a 256 -c -
    sh proofs/integration/verify.sh

The runner checks the TLC 2.19 jar and [source manifest](inputs.sha256),
copies inputs into a fresh temporary directory, disables Go downloads and
runs the Go overlays, extracted helpers and TLC with one worker. Logs stay
under the printed path. The [case list](integration/cases) requires every
configuration to run and specifies the expected invariant for each negative
control. The 34 configurations comprise 14 ordinary checks and 20 expected
violations, including the two previous regressions. All Go tests must pass.

The manifest pins the reviewed source revision, including the tagged FDB gateway.
If local edits differ, reproduce the committed tree without touching the
checkout. With TLA_JAR and the tool paths already exported, run the following
from the root of this commit.

    out=$(mktemp -d)
    git archive HEAD -- proofs $(cut -c 67- proofs/inputs.sha256) | tar xf - -C "$out"
    (cd "$out" && sh proofs/integration/verify.sh)

Inspect source changes before revising the manifest. The helper scripts
extract specific Go line ranges. Confirm the extracted functions and their
contracts still match the models when updating the pinned files. No cloud
or database service is needed for this entry point.
