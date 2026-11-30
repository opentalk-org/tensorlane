# Storage and mutations

## Editable rows

Only named editable table handles accept `append`, `update`, and `delete`. `append(rows)` collects the entire supplied iterable before encoding; an empty list makes no native append request. Records require a non-null `id`. `update(row_id, **values)` requires at least one value; `delete(row_id)` requests deletion of one id. These methods return `None` after their native request finishes, not a job handle.

Updating/deleting a missing id fails without a version change. Literal redefinition synchronizes the table to the supplied contents/order; unchanged literal data does not create another version. It is not append-only ingestion. Encoding can upload blobs before the later table mutation finishes, so “the row write failed” does not establish that no storage side effect occurred.

## Column and table rename

`Table.rename(old, new)` requires a named table. Native validation rejects empty/system names, active job use, a missing old column, and an occupied new column or recipe. Equal names return early. The storage change is a metadata projection/rename followed by recipe and coverage updates; cached values remain associated with the renamed recipe.

`Project.rename(old, new)` delegates to native table rename and returns a reopened table under the new name. It rejects invalid destination names, active jobs or publication, missing source, existing destination, and discovered view/source-table readers. Native storage rename precedes catalog updates. The method clears local caches but does not rewrite all previously held Python references to the new name.

## drop

`Project.drop(name)` dispatches by target kind:

| Target | Action |
| --- | --- |
| Table/view | Checks readers and running use, removes the definition, clears current rows through an empty latest version when present, and removes that source's contributed rows from writer tables. Earlier versions are subject to retention. |
| `cache:<op>` | Removes that op's cache entries so future computation misses. |
| Job id | Removes eligible job history and associated version references; current definition/latest-version ownership and running state can prevent deletion. Pinning does not override explicit drop semantics. |

Drop planning produces storage commit batches followed by deferred catalog cleanup. Catalog cleanup waits until those batches succeed. Multiple storage commits can precede an error, so this is not documented as an all-or-nothing transaction over every affected table.

## gc and pinning

`Project.gc(target=None)` returns the serialized native collection report. Default retention is seven days; `FG_RETENTION` accepts integer seconds or integer `s`, `m`, `h`, `d` suffixes, including zero. The background interval is one hour.

Without a target, collection applies retention while protecting latest/needed versions, pins, active readers, and in-flight files. A table/view target removes eligible old data without the age window. A cache target selects its cache. A job target first uses job-drop eligibility and then selects that job's output tables. Explicit collection does not bypass active-reader protections.

Report keys are `jobs_collected`, `jobs_forgotten`, `versions_removed`, `bytes_removed`, `cache_entries_removed`, `blobs_removed`, `copies_removed`, `workers_removed`, and `columns_dropped`. The counters describe the native collection work; they are not a guarantee of immediate remote provider billing changes.

`Job.pin()` protects retained outputs/history and required read versions from ordinary retention. A historical read whose version is gone raises `VersionGone` through the native error mapping.

## File access requirements

The required file API preserves `pathlib.Path` compatibility; it is not yet a guarantee of the current decoder. `open("rb")` provides seekable range reads, and `stat().st_size` uses known metadata without downloading. `str(path)` and `os.fspath(path)` materialize once and return a local filename when FUSE is unavailable; `read_bytes()` returns bytes as ordinary Python does. An untouched returned path retains its BLAKE3 hash with no download, rehash, or PUT.

Compatibility includes file-object reads through PyAV, soundfile, zipfile, tarfile, PIL, PyArrow, and h5py. Filename-only consumers such as ffmpeg and `mmap` use materialization or optional FUSE. FUSE is never required in unprivileged containers. Transport and caching are specified in [architecture](../architecture.md#5-storage-layout-and-tables); byte-count and compatibility checks are in [benchmarks](../benchmarks.md).

## Blobs and Project.get

Paths accepted by the codec become content-addressed blobs. SQL returns stored blob references; explicit decoding can download them into the local cache. Blob transfers support chunked uploads, but that does not change the Python literal-upload materialization described above.

| `get(ref)` input | Return/behavior |
| --- | --- |
| String | Treats it as a blob hash and returns a local `pathlib.Path`. It is not a table name lookup. |
| `Value` | Reads the committed call result, decodes one value, then follows field projections. Raises `LookupError` if not computed. Does not run the producer. |
| `Column` | Reads the entire named stored column ordered by `_pos`, combines chunks, and decodes it into Python values. An unnamed unpersisted expression is rejected. |
| Other | `TypeError`. |

Column `get` uses a direct native query with an empty recipe overlay, whereas `Project.sql` sends this handle's local recipes. Do not assume those paths apply identical local-definition masking. `get`, SQL conversion helpers, and actor reply decoding intentionally materialize data in the client.

