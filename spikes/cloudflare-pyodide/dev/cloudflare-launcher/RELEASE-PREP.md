# Containers Trial Release Readiness

**Prepared locally. Publication is held for the frozen-target release review,
owner approval, and fork settings checks.**
The rc10 candidate is `bd4ec407452c3b41cb3bbce94999f8a40fd163e9` on local branch
`t3/cloudflare-release-rc10`, for tag `v2.0.0-rc.2026113001`.
The approved release body is byte-identical at blob `e4d7f006`.
The candidate tree's copy of this file names an earlier rc10 commit.
Capacity protocol 2 gains additive `nativeStart` evidence negotiated by
`observe_start_outcome`. The actor awaits native `start()` to capture
its result. The numeric capacity and SDK protocol versions, minimum CLI
version, and database schema remain at their rc09 values. The CLI displays
destroy evidence as opaque JSON, including the new `late-placement` reason.

## RC10 Evidence and Qualification

Attempt 11 on rc09 reached the fenced placement path. Cloudflare returned
`missing` on 24 exact actor reads over 46.211 seconds. The guest never
enrolled, and Enable retired the reservation with its full charge.
The earlier receipt could represent a native rejection or a start that
returned before any visible placement. Image availability is a documented
placement factor. This trace does not establish regional propagation as
the cause.

The actor's start ticket now journals the request and result timestamps
and whether native start returned or rejected. It preserves a fixed error
name for a rejection. Only `TimeoutError` and `NetworkError` are treated
as transient. The native API documents synchronous errors for invalid
configuration. It returns before the container is ready and supplies no
documented structured scheduler error code. Bifrost retains no error
message, provider payload, or text-derived heuristic. [Cloudflare native
Container API](https://developers.cloudflare.com/containers/api/durable-object-container/)

The owned image journal records the first durable observation of
`ready` for the exact digest. Each native start records that timestamp
and the millisecond interval to the request. Older image receipts can have
an unknown ready time. [Image preparation API](https://developers.cloudflare.com/api/resources/containers/subresources/images/methods/prepare/)
[Cloudflare placement](https://developers.cloudflare.com/containers/concepts/placement/)

Enable may reserve one replacement after the original canary times out.
The same job and lease must own the first pin. It must have a closed exact
actor fence, committed absence settlement, and acknowledged registry
retirement. The actor must have no enrollment, ACK, SDK witness, observed
provider start or terminal state, or Bifrost destroy. The scoped stop
receipt must report no running container before stop. One of these
additional signals is required.

- A classified transient native rejection plus exact missing readback.
- A returned native start followed by at least 30 seconds of exact missing
  samples. Samples must be no more than eight seconds apart, with no
  contradictory exact read. A single 404 provides no replacement authority.

The second reservation goes through the existing quota, spend and seat
admission. Before booking it, Enable waits for the first pin's full hard
deadline plus three seconds of clock skew. The deadline includes the
start window, runtime allocation, and cleanup allowance. Enable releases
the transaction during the wait and rechecks the original lease, current
capacity, and exact-actor evidence before booking. The remaining time
must fit qualification, retirement, and the Workers witness before the
original Enable deadline.

The actor's scheduled alarm and start replay destroy a running placement
behind a destroyed ticket. A separate `late-placement` receipt preserves
the original stop evidence. Enable reads the exact retired actor's
advisory receipt before starting the replacement.

The replacement intentionally bypasses the first reservation's five-minute
qualification cooldown. Booking it records the second attempt and sets
the cooldown to ten minutes from the new booking. Successful qualification
clears the cooldown. The durable job cap is two. Enrolled or observed
runtime failures retain the existing terminal qualification behavior.
Capacity and the PlatformJob result keep both attempts and the replacement
reason. The generic PlatformJob retry history describes whole job attempts.

The hosted runner enforces its two-canary total in the installation policy.
If a replacement consumes that allowance, the trial can finish the
enabled workflow and Scale In, then goes directly to Disconnect.

## RC10 Review Verification

CT128 passed 549 focused API and contract tests, 30 persistence
cases, API quality, 34 runner tests, 31 Node tests, and 14 Docker
startup cases on the exact candidate. The delayed Docker placement
started after absence settlement. The alarm issued its destroy request
4 ms after the first hard deadline. Bifrost booked the replacement
3.14 seconds after that deadline, and the harness observed the first
placement stopped before the replacement's native start. Enable
succeeded, and teardown retained the foreign inventory and removed
all trial resources.

The full suites and remaining rehearsal modes are in progress. The
CT128 command ledger is `/tmp/bifrost-rc10-bd4ec4074-suite-control` on
Proxmox. Logs and artifacts use `/tmp/bifrost-rc10-bd4ec4074-*`.

The initial fixture assertion used 121 seconds as the entire pin
lifetime. The envelope also includes the start and cleanup allowances.
The corrected test uses that envelope and checks the cutoff and skew.
Pyright and Ruff also caught optional journal access and imports in
the test and rehearsal. Both checks passed after those corrections.

## Earlier RC10 Verification

CT128 verified candidate `09f8a3c84` with the committed source.
Backend tests bind-mounted that source into the cached test image.
The browser run built the client from the candidate source. Local Container
rehearsals used the same source with Miniflare, a deterministic provider
stub, and a Docker guest.

| Check | Result |
| --- | --- |
| Focused API and contract tests | 542 passed |
| Focused Container capacity persistence | 30 passed |
| Filtered Cloudflare, worker pool and remote platform e2e | 394 passed |
| `./test.sh quality api` | Passed |
| `./test.sh unit` | 14,888 passed, 148 subtests passed, 71 deselected |
| `./test.sh e2e` | 3,024 passed, 40 skipped |
| Client `npm run tsc && npm run lint && npm test` | Passed, including 4,520 Vitest tests in 669 files |
| `./test.sh client e2e` | 227 passed |
| Container runner tests | 34 passed |
| Container registry, relay and guest hook Node tests | 27 passed |
| Docker guest startup cases | 14 passed |
| Hosted-shaped local rehearsal modes | 24 passed, with 25 clean closing inventories |

| Native start rehearsal | Result |
| --- | --- |
| Start rejected | Replacement qualified with `transient-native-rejection` and a recorded `TimeoutError` |
| Start returned, placement missing once | Replacement qualified with `placement-never-visible` |
| Start returned, both placements missing | `CF_CONTAINERS_UNVERIFIED` after exactly two reservations |
| Canary ran and failed | `CF_CONTAINERS_UNVERIFIED` after one reservation |
| Completed work reported `failed/137` after destroy | Passed |

The first candidate's filtered e2e run found that the replacement fence
also blocked requalification after a previously successful pending proof
became invalid. Two diagnostics assertions omitted the additive per-canary
history. The corrected candidate preserves requalification after a pending
proof with ACK and SDK evidence has settled and retired. The absence retry
still requires its own exact actor and lease evidence. All three cases
passed on the corrected candidate in focused, filtered, and full e2e.

The full backend and browser runs started with 8,921 MiB and 8,730 MiB
available on CT128, respectively. Their sampled minima were 4,962 MiB and
5,761 MiB. The command ledger is
`/tmp/bifrost-rc10-09f8a3c84-suite-control` on Proxmox. CT128 logs and
artifacts use `/tmp/bifrost-rc10-09f8a3c84-*`.

## RC09 Verification

Attempt 9 on rc08 qualified with a signed canary ACK and SDK witness, then
committed a Cloudflare Container workflow as Success. Both placements were
reported as `failed/137`. The provider reported the stops 602 ms after the
canary ACK and 4.861 s after the workflow completed. Those intervals, and
the immediate destroy path, support the operator's explanation. They did not
record the time Bifrost requested the destroy.

Rc09 correlates an exact actor's acknowledged destroy and provider exit 137
when the stop falls within 30 seconds after the request. Missing, late or
unacknowledged requests leave exit 137 unexplained. The reason and verified
work completion time are advisory and do not decide qualification, settlement
or billing. Request reason `drain` covers stops without a more specific
verified trigger.

PlatformJob HTTP status and WebSocket progress retain the attempt ordinal,
structured error code and exception class for each retry, up to the job's
retry count. Older job rows report an empty history. No message text is
copied into that history.

Workers prewarm bookings from different launchers can still contend on the
same installation spend ledger row. An optional preparation that exceeds its
existing one-second database budget fails closed, logs
`prewarm_booking_io_timeout`, and leaves the dispatch available for ordinary
placement.

CT128 verified the exact source commit with 546 focused tests, 9 Container
persistence cases, and API quality. The focused selection ran DTO parity and
the CLI contract fingerprint. Client types were regenerated from OpenAPI.
The runner passed 33 tests, the Node suite passed 27 tests, and the direct
Docker startup suite passed 14 checks.

The local hosted-shaped rehearsal with `--exercise-exact-hosted-conditions
--exercise-destroy-137` completed Enable, overflow work, Scale In, re-Enable
and Disconnect. The two canaries and the workflow each settled an exact
`failed/137` placement and showed the matching destroy evidence in Capacity.
Disconnect verified four trial scripts and six trial namespaces absent, no
live reservations, and unchanged foreign inventory.

The first full unit run on `95ee02b68` passed 14,855 tests and failed ten
cases. Two older test fixtures used synthetic job rows without the new
`prior_attempt_failures` attribute. The current candidate updates those
fixtures and asserts the retry entry, the exhausted-attempt behavior, and
empty history for older rows. The focused selection verifies both files.
No runtime code changed after that first unit run.

The Proxmox command ledger is `/tmp/bifrost-rc09-81ca27598-suite-control`.
The candidate's CT128 logs and JUnit reports use the same prefix.
`./test.sh unit` passed 14,865 tests and 148 subtests, with 71 deselected.
The filtered platform selection
`./test.sh tests/e2e/platform -k "cloudflare or worker_pool or remote"`
passed 393 tests, with 931 deselected. Client TypeScript and ESLint passed,
as did all 4,519 Vitest tests in 669 files.

All 20 local hosted-shaped modes passed. The 21 closing inventory receipts
record zero trial leftovers and zero foreign drift. The sequence resumed
after the Proxmox backup, with each run gated on an idle CT128 and at least
8 GiB available to start.

| Command | Result | Start UTC | End UTC | CT128 available at start / minimum |
| --- | --- | --- | --- | --- |
| `./test.sh e2e` | 3,023 passed, 40 existing skips | 11:42:01 | 12:57:49 | 8,975 / 5,070 MiB |
| `./test.sh client e2e` | 227 passed | 12:57:53 | 13:33:57 | 8,887 / 5,833 MiB |

Memory was sampled every 30 seconds on CT128 and Proxmox. The full backend
run recorded 148 samples with a Proxmox minimum of 16,897 MiB available.
The browser run recorded 71 samples with a Proxmox minimum of 18,450 MiB
available. CT128 reported no running containers after the verification.
The backend unit suite also verified a single Alembic head.

## RC08 Review Follow-up

Settlement collects observations in memory and persists them after releasing
its worker lock and database session. Actor evidence writes are bounded and
best-effort. A provider read failure keeps its original exception even if the
evidence write also fails. The qualification poll releases its session before
the optional actor read. A failed post-spawn setup kills the guest before
reaping it. Startup exit 54 is limited to launcher setup, and the Capacity
panel shows the settled state and exit code when the last read has no values.

The CT128 command ledger for `c860fa5fc` is
`/tmp/bifrost-rc08-c860fa5fc-suite-control` on Proxmox. The focused selection
passed 422 tests, including DTO parity and the CLI contract fingerprint.
The pressure and persistence selections passed 2 and 8 cases. The complete
filtered platform suite passed 393 tests. Backend unit tests passed 14,857
tests and 148 subtests. API quality, client TypeScript, and client lint
passed, as did all 4,518 Vitest tests. The runner, Node, and direct Docker
startup checks passed 27, 27, and 14 checks.

The new `--exercise-guest-init-fault post-spawn-seccomp` rehearsal recorded
a real child killed by SIGKILL and reaped. The supervisor then enrolled its
diagnostic-only session and sent signed `keepcaps-enable` /
`PermissionError` / `EPERM` evidence. The provider recorded exit 39.
Disconnect verified absence with no live ledger rows.
All 19 hosted-shaped modes passed, with 20 closing inventory receipts
confirming no trial resources or foreign drift.

The single full `./test.sh e2e` run on the follow-up candidate passed
3,023 tests with 40 existing skips (02:17:00–03:35:32 UTC). CT128 was
idle at launch with 8,864 MiB available. Across 153 samples, available
memory reached a minimum of 5,186 MiB in CT128 and 16,362 MiB on Proxmox.
The transcript and JUnit report are on CT128 at
`/tmp/bifrost-rc08-c860fa5fc-full.log` and
`/tmp/bifrost-rc08-c860fa5fc-full-artifacts/test-results.xml`.

### Workers Prewarm Timeout

The original filtered run on `15cd01bde` passed 391 cases and timed out in the
Workers prewarm burst case while waiting for four preparations. PostgreSQL
canceled the scoped admission and spend query at 20:04:45 UTC. The private test
database excludes concurrent executors and data left by earlier cases.

An instrumented run in the original filtered order passed all 392 cases. The
scoped query cost was 507.45 with a JIT threshold of 100,000. Neither the
default plan nor the JIT-off control used JIT, and execution took under 2 ms
in both. The timings identify a normally fast query under this fixture.

The regression test adds 350 ms to each real scoped spend read while its
transaction holds the installation's activity row. Four concurrent bookings
therefore need more than the one-second I/O budget they start together, even
though each booking can finish within that budget on its own. Before the fix,
the test timed out at the same four-preparation assertion. PostgreSQL logged
a canceled scoped spend read and a canceled upsert waiting on the activity
row. The original log captured the cancellation without wait durations, so
it cannot identify which transaction first delayed that run.

Commit `4398c8c3d` queues bookings from the same launcher within their existing
preparation deadline. Each booking starts the unchanged one-second I/O timer
after it reaches the front of that queue. The bridge rechecks session
ownership before booking and still leaves the control send lock available.
The ledger remains the authority across launchers. Both prewarm cases passed
with the pressure fixture on that repair commit. The original test deadlines
and meter assertions were preserved. The focused, filtered, and full suites
on the follow-up candidate also passed both prewarm cases.

The ordered instrumented log and pre-fix pressure transcript are on CT128 at
`/tmp/bifrost-rc08-prewarm-instrumented-filtered-after-setup.log` and
`/tmp/bifrost-rc08-prewarm-pressure-red.log`.

## Initial RC08 Verification

The published rc07 Linux image reached READY locally with the hosted
capability mask, a one-CPU quota, and a 4 GiB memory limit. A second run
with reduced open-file and core limits also reached READY. The first
end-to-end fixture paired a cached API overlay with the published Linux
image, which preflight declined because their release revisions differed.
The matched published rc07 pair then passed qualification, overflow and
Disconnect with the exact capability mask and limits. Rc08 passed the
same journey. These checks did not reproduce the hosted failure.

The injected pre-hello pipe failure recorded signed `guest-pipes` /
`RuntimeError` evidence, provider exit code 50, and three exact-actor GETs
with retained start and stop timestamps in the job and Capacity status.
The Capacity page now displays the same evidence in its existing
qualification panel.
The focused rc08 selection passed 414 tests, including DTO parity and
the CLI contract fingerprint. Seven focused platform E2E tests and API
quality passed. The runner, Node, and direct Docker suites passed 27, 27,
and 14 checks.

The earlier backend run was interrupted after 1,643 passes and 40 skips
when the Capacity panel also needed to render the evidence. Its receipt
is retained under `7786416b9`. The subsequent run on `8b48922c3`
finished with 3,021 passes, 40 skips, and one static TLS ingress fixture
failure. The fixture advertised no handlers and correctly received
WebSocket 1008 under the new gate. The final candidate gives that static
test a normal workflow handler. The managed diagnostic-only exception
remains restricted to signed Container releases.
The corrected TLS test passed on `15cd01bde`. TypeScript, lint,
and all 4,517 client unit tests also passed on that SHA.
`./test.sh client e2e` passed all 227 Playwright tests.
`./test.sh unit` passed 14,849 tests and 148 subtests, with 71 deselected.

All 18 local `--containers-hosted-shape` modes passed. The 19 closing
inventory receipts report no trial resources left and no foreign drift.
Real seccomp tests refused bounding-set bits 0 and 1, respectively. Both
recorded a signed `bounding-drop` / `PermissionError` / `EPERM` diagnostic
and provider exit 37 before Disconnect.

The initial candidate's CT128 runs are tracked in
`/tmp/bifrost-rc08-15cd01bde-suite-control` on the Proxmox host.
Its full `./test.sh e2e` run passed 3,022 tests with 40 skips
(22:12:07–23:40:27 UTC). CT128 was idle at launch with 8,921 MiB
available. Across 170 samples, available memory reached a minimum of
5,021 MiB in CT128 and 12,349 MiB on Proxmox. The app publish,
package installation, and large-result reconnect cases all passed.
The transcript and JUnit report are on CT128 at
`/tmp/bifrost-rc08-15cd01bde-full.log` and
`/tmp/bifrost-rc08-15cd01bde-full-artifacts/test-results.xml`.

Both prewarm cases passed in that full run. The earlier filtered failure
and its repair are recorded above.

## RC07 Verification

On November 28, the single monitored `./test.sh e2e` run on `03ee50c27`
passed 3,022 tests with 40 skips (12:03:22–13:20:55 UTC). Proxmox's last
backup ended at 10:52:16 UTC. CT128 was idle at launch with 9,092 MiB
available. Across 151 samples at 30-second intervals, CT128's minimum was
5,062 MiB available and Proxmox's was 17,501 MiB. The nested Docker worker
reported at least 17,908,448 kB available in 149 samples, above the
9,832,887 kB fork-pressure cutoff for its reported memory total.

The candidate passed API quality and the 182-test selection covering the
guest, launcher, DTO parity, and CLI contract fingerprint. The platform
selection `./test.sh tests/e2e/platform -k "cloudflare or worker_pool or remote"`
passed all 392 selected tests. The new Capacity response fields are optional,
and the CLI emits the evidence as JSON, so only the fingerprint changed.
`./test.sh unit` passed 14,834 tests and 148 subtests. The 27 runner tests,
26 Node tests, and 14 direct Docker startup checks passed.
Client `npm run tsc` and `npm run lint` passed with the test-fixture mounts
used by Compose. The first standalone TypeScript command omitted those
mounts and could not resolve two test imports. The corrected run used the
same candidate source. ESLint reported 0 errors and 3,974 warnings, within
the existing 3,983-warning gate.

All 16 local `--containers-hosted-shape` rehearsals passed, with 17 closing
inventory receipts showing no foreign drift or trial leftovers. The
hosted-capability rehearsal reached READY with all five child masks at zero.
The real seccomp filters denied bounding bit 0 on the first drop and bit 1
after bit 0 succeeded. Each run recorded the signed `guest-init` fatal with
`bounding-drop`, `EPERM`, and the denied bit before Disconnect, with no
workflow handlers advertised. The API reported the canary as unverified,
the provider reported exit 1, and Disconnect verified absence.

Both earlier static workflow timeouts and all five previously open cases
passed with their existing assertions and deadlines:

- `test_publish_success_deduplication_and_requester_visibility`
- `test_bundle_failure_is_persisted_and_does_not_publish`
- `test_multiple_publishes`
- `test_package_available_after_installation`
- `test_remote_reconnect_keeps_one_side_effect_and_delivers_a_large_result`

The full transcript and JUnit report are on CT128 at
`/tmp/bifrost-rc07-03ee50c27-full.log` and
`/tmp/bifrost-rc07-03ee50c27-full-artifacts/test-results.xml`.
The 30-second memory series is on the Proxmox host at
`/tmp/bifrost-rc07-03ee50c27-full.memory`.

## Earlier CT128 Verification

The local Container startup comparison reproduced rc06’s failure with
PID 1’s inheritable mask equal to its nonzero Docker bounding mask. Rc07
reached READY with all five child masks at zero. The hosted-shaped run
verified injection on three Docker placements, two settled canaries, the
overflow workflow, and Disconnect with no owned resources remaining.
All 14 hosted-shaped rehearsals and 14 Docker startup checks passed,
including the deliberately injected post-scrub capability failure. The
focused API and contract selection passed 185 tests. The full unit run
passed 14,813 tests and 148 subtests. API quality, 27 runner tests, and 26
Node tests passed.

The original full backend E2E run on `021ea1b3f`
recorded 2,446 passes, 35 skips, two failures, and 19 setup errors before
pytest timed out in the service-owner takeover test. PostgreSQL had reported
a backend `SIGPIPE` and a crash recovery at 03:41:35 UTC. The final timeout
followed repeated service fork refusals at the 85% memory-pressure threshold.
The separate filtered platform run reported 390 passes and two static remote
workflow start/result timeouts.

The attempt-7 teardown log and `attempt-7-local-teardown.json` record eight
containers before cleanup and zero remaining Compose resources by 01:26:26 UTC
on November 28. The full backend, filtered backend, and browser runs started
at 02:22:42, 03:50:59, and 04:56:31 UTC. The hosted project had already been
removed. Docker's retained event history had no entries for the older window.
The cause of the PostgreSQL signal remains unconfirmed.

The isolated static comparison reproduced the pressure condition on both
release candidates. `test_remote_reconnect_preserves_cancellation_of_the_original_child`
timed out on both. `test_mixed_key_locals_complete_and_worker_accepts_next_execution`
timed out on rc07 and passed on rc06 after a delay. On both runs the static
executor reported `memory_pressured=true` while work remained pending. The
unbounded nested Docker runners (`memory.max=max`) read the Proxmox host's
65,552,580 kB total from `/proc/meminfo`, while CT128 itself reported its 12 GiB
allocation. During the rc07 timeout, the runner had 9,548,480 kB available,
which is 85.43% pressure. During the rc06 cancellation timeout it sampled as
low as 8,832,468 kB available, or 86.53% pressure. The static test fixture
constructs `Launcher` directly and does not call the baked-wheels, root PID 1
Container startup or its capability helpers. The comparison did not require
a product change or a timeout adjustment.

After the backup window, the same two-test selection passed on both exact
candidates. Rc07 passed in 25.64 s and rc06 (`57eb89041`) passed in 25.99 s.
CT128 started with 9,057 and 9,078 MiB available, respectively. The lowest
nested Docker samples were 22,546,852 and 22,653,668 kB available. Both were
well above the 9,832,887 kB threshold for the sampled host. This confirms the
static tests pass as written with adequate headroom and explains the pending
dispatches reproduced under pressure.

The single backend rerun (`./test.sh e2e`) on `021ea1b3f` ran 06:58:49–08:33:14
UTC and stopped at 82% with 2,459 passes, six failures, one error, and 35
skips reported before the hard timeout. PostgreSQL did not restart. The
provider-identity case and all 19 cases that had errored following the first
restart passed. The rerun observed both static workflow timeouts again and
stopped in `test_child_sigkill_restarts_with_new_attempt` after repeated
85% service fork refusals. Four early failures in application publish or
package installation also remain open. The hard pytest abort left no fresh
JUnit result. Use the test transcript for these partial counts.

The four additional failures were `test_publish_success_deduplication_and_requester_visibility`,
`test_bundle_failure_is_persisted_and_does_not_publish`, `test_multiple_publishes`,
and `test_package_available_after_installation`. The hard abort prevented a
final pytest traceback report that could identify each original cause.

The rerun started with 9,147 MiB available in CT128 and 12,355 MiB on the
Proxmox host. The 30-second samples reached minimums of 5,402 MiB and 7,680
MiB respectively. Nested Docker's application memory reading crossed the
85% cutoff in 250 of 362 samples. Docker lifecycle events showed only the
test Compose project. CT128's idle admission check alone does not establish
available memory for the static worker inside unbounded nested Docker.
Proxmox records also show a scheduled backup starting at 07:00:22 UTC,
93 seconds after the backend suite began. The backup overlapped that run.
Its presence does not independently establish a cause for each failed test.

TypeScript, lint, 4,516 Vitest tests, and 18 browser smoke tests passed.
The full browser run completed with 223 passes and four failures. The
Workers-only Capacity test waited five seconds for token rotation to show
`CF_MANAGEMENT_CREDENTIAL`. The job recorded that result after 5.544 seconds.
The other failures were an impersonation logout timeout, a realtime-policy
fixture setup timeout, and a Solution activation job still running at the
test deadline.

The earlier green rc06-era verification is retained under `60626bc42`
(3,019 backend E2E and 227 browser passes). In that browser run the Capacity,
impersonation, realtime-policy, and Solution cases took 21.6 s, 23.3 s, 2.8 s,
and 10.3 s respectively. Rc07 does not change the Workers token rotation
handler, the static launcher, or the browser code. Its Capacity status
change applies only when Containers is opted in. The 5.544 s measurement
establishes why the original five-second browser assertion missed the result.
That timing does not, by itself, establish why the worker took 5.544 seconds.

The single full browser rerun (`./test.sh client e2e`) ran after backup
completion, 10:52:33–11:28:07 UTC, and passed all 227 tests. Its 30-second
memory samples reached minimums of 5,857 MiB available in CT128 and
20,813 MiB on Proxmox. The nested workers stayed below the pressure cutoff
in all 68 samples. The four formerly red specs passed with their existing
assertions and timeouts.

| Spec | Green rc06-era run | Earlier rc07 failure | Monitored rc07 pass |
| --- | ---: | --- | ---: |
| Workers-only Capacity | 21.6 s | Rotation took 5.544 s before returning `CF_MANAGEMENT_CREDENTIAL` | 22.5 s total, 2.730 s for rotation |
| Impersonation | 23.3 s | Logout hit the 30 s test deadline | 20.9 s |
| Realtime policy | 2.8 s | Fixture setup hit the 30 s hook deadline | 2.8 s |
| Solution reactivation | 10.3 s | Activation remained `running` at the 30 s deadline | 11.9 s |

## Fork, workflow and tag

- `git ls-remote --symref personal HEAD refs/heads/main` reported that the
  fork defaults to `main` at `27b7e39175769b2ab4ea8629b8a1f9dd81e529d5`.
  That commit is local and is outside the candidate's ancestry. The proposed
  trial branch was absent during that check. The first trial then used that
  branch for its failed release attempt.
- Comparing `.github/workflows/ci.yml` at fork main and the spike shows the
  spike adds qualified Workers packaging, signed Linux assets, and release
  staging followed by image promotion. **Both comparisons before the routing fix hard-code
  `ghcr.io/gobifrost/bifrost-api` and `ghcr.io/gobifrost/bifrost-client`.**
  On the spike the Linux image would also target
  `ghcr.io/gobifrost/bifrost-api-cloudflare-linux`. The tagged commit's
  workflow is what matters for this release.
- The release candidate derives package paths from the lowercased repository
  owner, checks it against the repository name, and gates all registry writers
  on that check. Fork destinations are
  `ghcr.io/mtg-thomas/bifrost-api`, `ghcr.io/mtg-thomas/bifrost-client`, and
  `ghcr.io/mtg-thomas/bifrost-api-cloudflare-linux`. Verify these paths cover
  digest pushes, cache writes, signatures, attestations and promotion.
  The guard rejects literal upstream destinations on tags and missing trial
  variables on fork tags. The ten-digit date-based RC namespace is reserved
  for fork trials and rejected on upstream. Ordinary upstream tags retain
  optional packaging. The workflow uses the fork's `GITHUB_TOKEN`.
- The fork published rc05 from `567e14263fbd204edcc5cb783e975697bb050adf`.
  The fork then published rc06 from `57eb89041479db9d62e900ebaa1803dee2f0e5b0`.
  The fork published rc07 from `03ee50c27`. Hosted attempt 8 reached no
  control connection or hello, and the actor response did not survive.
  The fork published rc08 from `c860fa5fc`. Hosted attempt 9 qualified and
  ran one Container workflow.
  The fork published rc09 from `81ca27598`. Hosted attempt 11 missed the
  canary actor on every exact read.
  The proposed tag is **`v2.0.0-rc.2026113001`**. Check both
  remotes for that exact tag and confirm the fork trial branch at the approval
  gate. The ten-digit suffix reserves it for fork trials and keeps the
  prerelease off `:latest`.
- CI strips the leading `v` and sets both the API version and
  `workers.release_version` to `2.0.0-rc.2026113001`. The version exceeds
  the CLI floor of `1.4.3`, and the API reconstructs the exact tag from the
  packaged Workers version. The CLI tarball uses PEP 440 metadata
  `2.0.0rc2026113001`. The signer identity would be
  `https://github.com/MTG-Thomas/bifrost-upstream/.github/workflows/ci.yml@refs/tags/v2.0.0-rc.2026113001`.
- The three plugin manifests match the prerelease version. The tag workflow
  selects `product-updates/release-bodies/v2.0.0-rc.2026113001.md` by exact
  filename. The earlier approved candidate bodies are retained.
  The general `scripts/release-check.sh` preflight requires a separately
  rendered Product Updates body with reviewed inventory metadata. The fork
  workflow checks the exact-tag body and prepares approved in-app updates
  separately.

## Publication commands for owner review

These commands pin the current local candidate for review. If the approved
body or release inputs change its SHA, refresh this pin before approval and
publication. Recheck both remotes for the exact tag and the fork for the
destination branch. Use only the explicit `personal` refspecs below.
Never use `git push --tags` or `git push --follow-tags`. The commands remain unrun.

```sh
git tag -a v2.0.0-rc.2026113001 bd4ec407452c3b41cb3bbce94999f8a40fd163e9 -m "Cloudflare Containers Trial"
test "$(git rev-parse 'v2.0.0-rc.2026113001^{commit}')" = bd4ec407452c3b41cb3bbce94999f8a40fd163e9 || exit 1
git -c push.followTags=false push personal bd4ec407452c3b41cb3bbce94999f8a40fd163e9:refs/heads/trial/cloudflare-containers-20261124
git -c push.followTags=false push personal refs/tags/v2.0.0-rc.2026113001:refs/tags/v2.0.0-rc.2026113001
```

The tag runs the full CI test suite on the fork's GitHub Actions before
publication. Release outputs and signing are described below.

## Fork settings to verify

| Item | Checked in source | Owner verification |
| --- | --- | --- |
| `QUALIFIED_WORKERS_RUNTIME_URL` | CI downloads the exact qualified runtime over HTTPS without credentials. The builder pins SHA-256 `11ade0a1ea1b117d577803cff87d1c3c4074d793df5bcb17a9f473923e55f254`. | Confirm the fork repository variable and anonymously readable URL. Bringing up a new public runtime artifact would need to be included in the approval. |
| `QUALIFIED_WORKERS_METER_BOUNDS` | Use exact JSON from `api/src/services/worker_pool/cloudflare_meter_bounds.json` on the release commit. The builder checks the bounds and bundle fingerprints. | Confirm the value in Actions variables and match it to the release commit. |
| `CONTAINERS_RELEASE_RATES` | Required for a fork tag. The workflow verifies all three packaging variables before registry writes and checks the Containers artifacts before staging the release. Exact proposed JSON below. | Confirm the configured value or approve setting it. |
| Workflow token | Uses GitHub's built-in `GITHUB_TOKEN`. No custom secret, Cloudflare token, PAT, or static signing key is referenced by the release workflow. | Confirm access to push the approved branch and tag, tag rules, and policies permitting the job-scoped token permissions. |
| Actions and GHCR | Image jobs request `packages: write`, `id-token: write` and `attestations: write`. Release staging requests `contents: write`, `id-token: write` and `attestations: write`. Promotion requests `packages: write` and `contents: write`. | Confirm Actions enabled on the fork, pinned actions and GitHub-hosted runners allowed, GitHub OIDC and attestations available, and package creation and writes permitted. Give the fork repository Actions access to any existing destination packages. |
| Public reads | The API fetches the three GitHub Release assets anonymously and checks the public Linux OCI digest. | Confirm the release assets can be made public. After the package exists, make only the Linux package public under the approved scope and verify an anonymous digest read. Arrange authorized pulls for API and client images if private. Retain the release, assets and Linux image after the trial. |

## Tag workflow, by job

1. `windows-credentials`, `lint`, `test-client-unit`, `test-unit`,
   `test-client-smoke`, the three `test-e2e` shards and
   `test-azure-object-storage` run the gates. `test-e2e-gate` requires the
   relevant results. Merge-queue candidate and main dev publication jobs
   skip this tag. The trial branch name alone does not match a publication push trigger.
2. `build-api` verifies the plugin versions, bundles approved product
   updates, and builds the qualified Workers release twice to compare output.
   It bakes the exact tag's cosign verifier identity into the amd64 API image,
   pushes by digest, and signs and attests that digest. It builds the matched
   Linux image from that API digest and pushes `sha-<full-release-commit>`.
   It signs the manifest as a blob, covering the OCI, wheel, module and Workers
   digests and rates. Its run artifact holds the manifest, Sigstore bundle and
   provider module. Linux authenticity is verified through that signed manifest.
3. `build-client` bundles approved product updates and builds the amd64
   production client with the same version. It pushes by digest, then signs
   and attests that digest.
4. `create-release` verifies the release body, downloads the Linux artifact,
   and stages a draft GitHub prerelease. It adds the source tarball, SHA-256
   and Sigstore bundle, optional type stubs and their signature when present,
   and `cloudflare-containers-manifest.json`,
   `cloudflare-containers-manifest.sigstore.json`, and
   `cloudflare-containers-container-registry.mjs`. It attests the source
   tarball and reads back and compares the three Linux asset bytes.
5. `promote-release-images` applies and checks the API and client prerelease
   and SHA tags against the immutable digests, then publishes the draft.
   Cosign operations are public transparency effects. Include the API and
   client image signatures, Linux manifest and source tarball signatures,
   and any optional stub signature in the Rekor approval.

## Proposed signed rates and caps

The fork variable values are owner checks. The following proposed
`CONTAINERS_RELEASE_RATES` uses the locally rehearsed values. The release
schema pins the instance-second rate and outbound rate. The control and cleanup
values are proposed inputs to approve and verify in the published manifest.

```json
{"version":"standard-1-v1","instance_second_usd":"0.00002056","outbound_gb_usd":"0.05","control_usd":"0.000001","cleanup_seconds":60}
```

For `r=0.00002056`, `e=0.05`, `f=0.000001`, and `c=60`, the live
Container reservation allowance is **$0.01591282**, the expected Container cost
is **$0.00569450**, and the two supporting allowances sum to **$0.013279415**.
Following the [trial formulas](PHASE3-CONTAINERS-HOSTED-TRIAL.md), round up to
get **$0.03 live target** and **$0.02 settled cap**. Add the independently
rounded **$0.02 cleanup allowance** to the live target to get **$0.05 abort**.
Confirm the exact signed inputs and combined monthly floor during preflight.

## Private runner config

Use a fresh, dedicated Compose installation with the approved images pinned
by digest, normal provider adapters, no host-published API or worker ports,
and an empty opening ledger. Prepare separate hosted Compose files with
names matching the private config.
Use the previously approved shared account and zone. Check the exact trial
script names, namespace script references, application name and registry
repository for collisions before activation. Retain unattributed rows in the
foreign inventory. Verify the foreign inventory after Disconnect and check
that journaled namespace IDs are absent. Run the current harness against the
published rc10 image pins. See the
[hosted response audit](../e2e/CONTAINERS-HOSTED-RESPONSE-AUDIT.md).
For Existing HTTPS the zone is operator metadata and the
runner does not send it or mutate DNS. The `.env` operator credentials and
the runner config stay private. Set the config mode to `0600`.

```json
{
  "account": "<PRIOR_WORKERS_ACCOUNT_ID>",
  "zone": "<PRIOR_WORKERS_ZONE_ID>",
  "hostname": "<APPROVED_EXISTING_HTTPS_HOSTNAME>",
  "project": "bifrost-test-containers-hosted",
  "network": "<PRIVATE_COMPOSE_NETWORK>",
  "compose_files": ["trial-hosted-compose.yml", "trial-hosted-overlay.yml"],
  "managementToken": "<EXPIRING_ACCOUNT_SCOPED_TOKEN>",
  "live_target_usd": "0.03",
  "live_abort_usd": "0.05",
  "settled_cap_usd": "0.02"
}
```

After rc10 is published and approved for the trial, pin the Compose project
to its published API and client digests and verify the signed Linux digest.
From that project directory, call the runner from the separate candidate
checkout using the approved private config.

```sh
python3 /absolute/rc10-harness/spikes/cloudflare-pyodide/dev/e2e/combined-rehearsal.py \
  --containers-hosted-shape --hosted-containers-config /absolute/private/containers-trial.json
```
