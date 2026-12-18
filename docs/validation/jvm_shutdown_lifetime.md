# JVM bootstrap thread lifetime

## Defect and owner

A JVM first started by a Python executor worker leaves that thread attached as
Java's non-daemon `main` thread. `ImageJRuntimePolicy.initialize` previously let
that attachment outlive initialization. Disposing the ImageJ gateway does not
release a Python thread's JNI attachment. Destroying the JVM on Python's main
thread therefore waited for the still-live worker, or retained a Java thread
whose underlying native thread had already exited.

The original controller stack reaches `cleanup_backend_connections` →
`BioFormatsJavaContext.shutdown_instance` → `ImageJRuntimePolicy.shutdown` →
`scyjava.shutdown_jvm` → `jpype.shutdownJVM`. Its retained crash report names a
non-daemon Java `main` on native thread 399475 while Python cleanup ran on native
thread 397076. This report diagnoses the attachment lifetime; it does not
establish the cause of the separate VM thread-dump crash.

The fresh-JVM branch now releases its startup-thread attachment in `finally`,
including initialization failures after JVM startup. The already-running-JVM
branch does not detach a caller's pre-existing attachment. JPype's normal later
Java calls automatically attach Python threads as daemons. Gateway disposal and
actual JVM destruction remain unchanged, with `destroy_jvm = True`.

The touched local JPype configuration import now uses the existing optional
`FileFormatDependency` loader. `JPypeShutdownConfig` describes the upstream
module's one used setting at that loading boundary; the cast keeps the actual
module, rather than wrapping it or assigning an undeclared `ModuleType` attribute.
Importing PolyStore does not eagerly require the Bio-Formats extra. No shutdown
timeout, catch, forced process exit, or alternate cleanup path was added. Three native `PatchTargetOperation` stages previewed
cleanly and applied the two product-file changes.

## Real consumer

In a fresh process with the Bio-Formats dependencies installed:

```sh
PYTHONPATH=src .venv/bin/python tools/qualify_bioformats_shutdown.py /path/to/source.lif
```

The driver reads metadata through `BioFormatsJavaContext.open_reader`, closes the
reader, and calls the public process-resource cleanup while its actual executor
is still alive. It records Java thread state and requires the JVM to be stopped
when cleanup returns. It decodes no image planes and writes no source data.
JPype cannot restart a destroyed JVM, so each process owns one lifecycle.

Actual qualification used JPype 1.8.1, the declared bundled Java 21.0.7, and
`OPC 091924.lif` (24 series; first series 512×512×29):

| Source / path | Observation |
| --- | --- |
| Baseline `ab3e302060ca0b76fe6ab0cd5fb4562bb2d7a059`, worker startup | Reader closed; Java thread `main`, daemon false; real cleanup did not return within the 90-second child bound. |
| Repaired source, same worker consumer | Java thread `Thread-3`, daemon true; cleanup returned with JVM stopped; process exited 0 with the executor kept alive until cleanup returned. |
| Repaired source, main-thread startup then dispose/reinitialize | Both real metadata reads succeeded; gateway disposal kept the JVM available; process cleanup stopped it; repeated cleanup returned; process exited 0. |
| Repaired source, actual malformed TIFF on worker | Bio-Formats raised `FormatException`; cleanup still returned with JVM stopped and the process exited 1 with that exception, rather than hanging or swallowing it. Java exception formatting after JVM destruction cannot recover its former Java message. |

These are metadata/lifecycle results, not a pixel-pipeline result or a speedup
claim. No parent controller, environment, or retained scientific output was
changed. The diagnostic bound killed only the owned failing baseline child.
An earlier attempt expired in the shared HeavyRun queue without starting a JVM;
it is not counted as a consumer run.

The retained receipt directory is
`/home/ts/.cache/agent-scratch/pi-openhcs-bioformats/`:

- `shutdown-baseline-child.log`, `shutdown-baseline-result.json`
- `shutdown-native-preview.log`, `shutdown-native-apply.log`
- `shutdown-repaired-child.log`, `shutdown-repaired-result.json`
- `shutdown-public-paths.json`, `shutdown-main-reuse-child.log`,
  `shutdown-reader-error-child.log`

The runtime/optional-dependency source hashes are recorded beside the actual
consumer outcomes. The driver added a post-cleanup stopped-JVM check after the
first successful worker run; that run itself already recorded `jvm_started=false`.
The final driver drops a nonessential version-output field; the actual runtime
version above was recorded by the original run. The typed-configuration candidate
is exercised again by `shutdown-final-worker-{child.log,result.json}`.
