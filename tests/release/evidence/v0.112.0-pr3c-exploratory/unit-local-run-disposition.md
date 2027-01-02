# Unit test local-run disposition

`just test-unit` was run first inside the restricted sandbox. It exited 101:
2,867 passed and five `metrics_server` tests failed while binding their local
socket at `src/metrics_server.rs:260`, each with OS `PermissionDenied` /
`Operation not permitted`.

The exact same command was rerun with host socket access and exited 0: 2,872
passed, zero failed, zero ignored. This is an environment restriction followed
by a passing rerun; the first result is retained as a blocker disposition and
was not treated as a pass.
