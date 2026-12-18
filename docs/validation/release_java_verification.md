# Java requirements behind the release-verification repair

## Failed immutable release

Run 50328712478 for `v0.6.14` failed at step 5, **Test release candidate**.
Its two failures came from `_ScyJava.jimport` accepting only
`java.lang.System`, although fresh initialization now correctly requests
`java.lang.Thread` to release its bootstrap attachment. Build and upload never
ran. The annotated tag remains unchanged at
`5e43eb449d9ff8428f02def1a5099e5ddf115a72`.

This candidate prepares version 0.6.15. It does not change the product runtime,
remove tests, skip a release step, add an xfail, or relax unexpected Java imports.

## Requirements retained

`test_runtime_selects_bundled_java_before_initialization` requires the declared
bundle target and `JAVA_HOME`, `fetch=never`/Java 21, removal of unrelated Maven
endpoints, one materialization, gateway compatibility, and explicit JVM
destruction. All those assertions remain. The simulated dependency now also
records the required thread detachment, checked once after fresh startup.

`test_runtime_retries_initialization_only_before_jvm_start` requires three
attempts after two pre-start failures and the supplied delay sequence. Those
assertions remain, with one detachment required after the successful startup.
The existing active-JVM case also requires no detachment of its caller's
attachment.

The fixture provides exactly `System` and `Thread`; it rejects unknown classes
and class requests before simulated startup. Its thread provider records calls
instead of silently accepting an arbitrary name or returning a wildcard stub.
The local configuration imports are replaced with the existing typed optional
module loader. Test signatures, parameterization, and release workflow stay
unchanged. These fixture observations are not evidence of a real JVM shutdown.

## Real Java evidence

`tools/qualify_imagej_initialization.py` exercises the actual production
`FIJI_IMAGEJ_RUNTIME` policy, real ImageJ module, cached Fiji/Java distribution,
Java imports and destruction. It runs in a fresh process and keeps its actual
executor alive through cleanup. Only named failures around the real ImageJ
initialization call are injected:

```sh
PYTHONPATH=src .venv/bin/python tools/qualify_imagej_initialization.py --failures-before-start 2
PYTHONPATH=src .venv/bin/python tools/qualify_imagej_initialization.py --failures-before-start 0 --fail-after-start
```

The first consumer records three attempts: two injected failures while no JVM
exists, followed by real startup. The second creates the real gateway and then
injects a failure; the policy propagates it without another attempt. Both use the
unchanged production retry schedule `(1.0, 2.0)`.

Both consumers verify the actual bundle target, active bundled `JAVA_HOME`,
fetch/version constraints, cleared endpoints, environment restoration, gateway
compatibility, and `destroy_jvm=True`. Both complete with the JVM stopped. The
injected endpoint is checked before delegation so a broken clear cannot trigger
a Maven download. Java itself is never replaced with a simulated module.

The earlier real LIF worker/reader-close, main-thread dispose/reuse and error
cleanup evidence remains valid: the library's Python source is unchanged in
this candidate. No pixel data, scientific parameters, parent processes or parent
environment were changed. No local unit suite or publication retry was run.

Receipts are under
`/home/ts/.cache/agent-scratch/pi-openhcs-bioformats/publication-0.6.14/`:
`diagnosis.json`, `actual-requirements.json`, `actual-prestart-retries.log` and
`actual-poststart-failure.log`. The candidate's source/assertion comparison and
full structural audit are separate from the real-JVM results.
