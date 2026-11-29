# Container Startup Before Hello

Hosted attempt 8 ended with no API WebSocket upgrade and no enrolled hello.
The actor identifier survived teardown, but the journal had recorded neither
a placement start nor the provider's exit metadata. The evidence supports
provider launch failure, a process exit before hello, and an upstream
transport failure. It cannot distinguish among them.

The unmodified published rc07 Linux image reached READY in Docker with
PID 1 inheritable and bounding masks both set to `0xabac35fb`, a one-CPU
cgroup quota, and a 4 GiB cgroup limit. The same setup reached READY with
the file-descriptor limit reduced to 1,024 and core dumps disabled.
Docker's kernel and userspace CPU discovery differ from the hosted VM.
The capability drop reads only the bits in `/proc/self/status`. It does not
consult `/proc/sys/kernel/cap_last_cap`, and Docker refused a direct mount
over that procfs file.

Before hello, startup failures are reduced to a fixed step, a bounded
exception class and errno class, and a capability bit for a bounding-set
drop. When startup fails with valid identity and credentials, the launcher
sets and verifies no-new-privileges, verifies that it has dropped its
privileges, and opens the existing signed control session with no handlers.
It sends one `guest_fatal` and exits. The API never routes a canary to
that session. A setup failure after spawning kills the child and waits
for it with the existing forced-stop bound. The local post-spawn seccomp
rehearsal stops the child before denying the supervisor's keep-caps
operation. It verifies SIGKILL and a completed reap before the signed
fatal and provider exit 39 are recorded.

The process returns the step code whether the signed report is delivered
or the process cannot establish a safe reporting identity or connection.
An invalid identity, bad ingress or release pin, or unavailable credential
prevents authenticated reporting. A provider can also fail to allocate or
run PID 1 at all. In those cases an actor GET is the independent evidence
source. The existing runtime watchdog still exits with code 124.
An import failure in `container_entrypoint.py` or at module scope before
the launcher guard can still exit with Python's default code 1.

| Code | Step | Code | Step |
| ---: | --- | ---: | --- |
| 32 | supervisor-identity | 44 | keepcaps-disable |
| 33 | single-thread | 45 | guest-spawn |
| 34 | capget | 46 | control-headers |
| 35 | inheritable-clear | 47 | launcher-identity |
| 36 | bounding-read | 48 | launch-pins |
| 37 | bounding-drop | 49 | launch-lifetime |
| 38 | no-new-privs | 50 | guest-pipes |
| 39 | keepcaps-enable | 51 | guest-grant |
| 40 | setgroups | 52 | guest-start |
| 41 | setresgid | 53 | control-credential |
| 42 | setresuid | 54 | launcher-setup |
| 43 | supervisor-capset | | |

Enable records paced exact-actor GETs from the authenticated pending
qualification receipt. Retirement and Disconnect record subsequent GETs
for the same actor. The existing Capacity deployment status and Enable
job evidence show the first and last read time, GET count, latest read
result, and the latest confirmed state, start, stop, and exit code.
A later 404 preserves the last present observation. A failed placement
without a start retains its exit code. Settlement collects sanitized
readbacks without another database checkout. After its transaction
exits, the diagnostic write gets up to one second for checkout and
persistence. Failure preserves the settlement result or original
provider error. The readiness, ownership, settlement, and billing
predicates use their independent observations.
