# Running xml-succinct on Databricks Serverless

The whole reason this is a *Python* DataSource with a CPython native extension
(not a JNI/JAR DataSource) is that **Databricks Serverless blocks JVM native
libraries** (`.so`/JNI → `UnsatisfiedLinkError`, no init scripts, no custom
images). A pip-installed CPython extension is loaded by the Python interpreter,
not the JVM — the same mechanism as pyarrow/pandas — so serverless allows it.
Requires **serverless environment version 2 / DBR 15.4+** (Python DataSource
API with Arrow batch support).

## 1. Build the wheel (manylinux x86_64 — Databricks executors are Linux)

A wheel built on macOS/arm64 will **not** run on Databricks. Build a
manylinux x86_64 wheel with the maturin Docker image (mount the parent dir so
the `../xml-dom-compress` path dependency resolves):

```bash
docker run --rm --platform linux/amd64 \
  -v /path/to/Documents:/io \
  -w /io/pyspark-succinct \
  -e CARGO_TARGET_DIR=/tmp/target \
  ghcr.io/pyo3/maturin build --release --out /io/pyspark-succinct/dist
# -> dist/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl
```

The wheel is `abi3` (one wheel for CPython 3.9+) and manylinux2014-compliant
(maturin runs the compliance check), so it installs on any current Databricks
serverless Python.

## 2. Upload the wheel

Put the wheel somewhere the job can `pip install` from — simplest is a Unity
Catalog **Volume**:

```bash
databricks fs cp dist/xml_succinct-*.whl \
  dbfs:/Volumes/main/default/wheels/  # or use the UI / databricks CLI
```

## 3. Create the serverless job

Job task = **Python script** on **Serverless** compute, with the wheel as an
environment dependency. Either:

- **UI**: Job → Task → Compute = Serverless → *Dependent libraries* → add the
  wheel from the Volume path.
- **Environment spec** (jobs YAML / API):

```yaml
tasks:
  - task_key: parse_xml
    spark_python_task:
      python_file: /Workspace/Repos/.../databricks/run_job.py
      parameters: ["/Volumes/main/default/xml/wiki.xml", "page"]
    environment_key: default
environments:
  - environment_key: default
    spec:
      client: "2"          # serverless environment version 2
      dependencies:
        - /Volumes/main/default/wheels/xml_succinct-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl
```

## 4. Or try it in a serverless notebook first

```python
%pip install /Volumes/main/default/wheels/xml_succinct-0.1.0-*.whl
dbutils.library.restartPython()

import json
from xml_succinct import XmlSuccinctSource
spark.dataSource.register(XmlSuccinctSource)

cols = json.dumps([
  {"name":"title","kind":"text","path":["title"],"type":"utf8"},
  {"name":"id","kind":"text","path":["id"],"type":"int64"},
])
df = (spark.read.format("xmlsuccinct")
      .option("rowTag","page").option("columns", cols)
      .load("/Volumes/main/default/xml/wiki.xml"))
df.count(); df.show()
```

## What runs where

- `partitions()` on the **driver**: lists files, plans byte ranges
  (small→bin-packed, huge→128 MB range splits, unsplittable→one task).
- `read()` on each **executor**: reads its byte range, calls the Rust core
  (GIL released) to parse+extract, yields an Arrow `RecordBatch`.
- Spark unions the batches into the DataFrame. No DOM is shipped or merged;
  each task parses locally and emits columns.

## Known v1 limitations

- Single `rowTag` per read (heterogeneous record types need multiple reads).
- UTF-8 input only (transcode ISO-8859-1 sources first).
- Column selectors: child-tag paths + attributes; nested-list projection
  beyond one repeated level is not yet supported.
