# Example pipelines

Each file runs as it is; the commands only print, so they are safe to try.
Check them all with `rustflow validate examples/*.yaml`.

| File | Shows |
|---|---|
| [`hello.yaml`](hello.yaml) | the smallest pipeline |
| [`daily-etl.yaml`](daily-etl.yaml) | a schedule, parameters, shared defaults, retries, the scheduled interval |
| [`pass-outputs.yaml`](pass-outputs.yaml) | one task handing JSON to the next |
| [`fan-out.yaml`](fan-out.yaml) | one copy of a task per list element, then a combining step |
| [`dataset-producer.yaml`](dataset-producer.yaml), [`dataset-consumer.yaml`](dataset-consumer.yaml) | a pipeline started when another updates a dataset |
| [`alert-on-failure.yaml`](alert-on-failure.yaml) | a check allowed to fail, and an alert step that runs only on failure |
| [`container-task.yaml`](container-task.yaml) | a heavy step in its own container on a separate worker pool |

Run one by hand:

```sh
rustflow run examples/hello.yaml
rustflow run examples/daily-etl.yaml --param target=production
```

The dataset pair only makes sense under `rustflow serve`, with both files in
the `--pipelines` directory. `container-task.yaml` needs a worker started
with `--pool heavy --container-backend docker` (or `podman`, or
`kubernetes`).

The pipelines in [`deploy/kubernetes/pipelines/`](../deploy/kubernetes/pipelines/)
are the shapes used for a side-by-side trial; see
[`docs/trial/side-by-side.md`](../docs/trial/side-by-side.md).

Every key is described in
[`docs/pipeline-reference.md`](../docs/pipeline-reference.md).
