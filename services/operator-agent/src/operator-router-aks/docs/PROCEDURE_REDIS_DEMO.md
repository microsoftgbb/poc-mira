# Local synthetic Redis trial

This foreground demo uses only invented notebook colors, an owned Redis child,
and loopback HTTP. It neither imports the main router nor requests cloud tokens,
models, Work IQ or tenant data. It does not open operational corpus assets.

Install `requirements-redis-demo.txt` in a local virtual environment and provide
an existing `redis-server` executable:

```console
python -B tools/procedure_redis_demo.py --help
python -B tools/procedure_redis_demo.py --redis-server /path/to/redis-server
```

Inspect the printed loopback address and supported interactive commands. The
trial starts BLUE content; publishing GREEN, rollback and withdrawal exercise
real generation changes and the same read-only distribution runtime.
This tests mechanics, not production permissions or publisher authenticity.

State is created under `.procedure-redis-demo-*` in this project and removed on
normal exit/interruption. Persistence is disabled. Readiness is checked against
the exact owned Redis PID before writes; port conflicts/races fail rather than
touching another server. Cleanup terminates only owned children.
After an uncatchable process kill, inspect ownership before removing residue.
Never reuse the demo's unauthenticated loopback configuration in production.

```console
PROCEDURE_TEST_REDIS_SERVER=/path/to/redis-server \
  python -B -m unittest discover -s tests -p 'test_procedure_redis_demo.py' -v
```

The tests cover real loopback HTTP, update/rollback/withdrawal, failure cleanup,
port ownership and the absence of cloud backend imports.
