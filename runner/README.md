# Touchstone Runner

The Runner image contains the Python optimizer and the static OCI execution helper. Build it from the repository root.

```sh
docker build -f runner/Dockerfile -t touchstone-runner .
```

Publish the image to the execution cluster's registry and use its digest in the platform's `runner.image_ref`. Each optimizer Pod contacts the trusted Runner gRPC endpoint using its own environment credential. It runs an IPython child in `/workspace` and exchanges snapshots as relative paths with base64-encoded file contents. Each optimizer transfer permits up to 20 MiB of file data inside the 32 MiB Runner message limit. A repeated Cell number retrieves its recorded result. A timeout ends the IPython process, and the controller can still archive regular workspace files before releasing that Pod.

## OCI programs

Agent and Verifier images expose an explicit command that runs in `/workspace`. Read one JSON object from standard input and write a single JSON value to standard output. Send diagnostic output to standard error. A nonzero process exit status fails the attempt.

- An Agent receives `input`, `instruction`, and the pinned `model`, with optional `metadata`, `model_options` and `harness_directory`. It can emit plain JSON or the SDK envelope containing `output` and `observations`. Any file to be consumed by the Verifier must be written to a workspace path declared by the task.
- A Verifier receives `actual`, `expected`, and `artifacts`. The paths in `artifacts` refer to declared files staged into its workspace. It emits `{"scores":{"metric":0}}` with numeric values under the metric names declared by its published version.

For Python commands, the Runner source package also includes a small SDK with no external dependencies. Install it without the `optimizer` extra in your task image. The verifier below scores an exact match between `actual` and `expected`.

```python
from touchstone_sdk import read_input, verification_result

request = read_input()
verification_result({"correctness": int(request["actual"] == request["expected"])})
```

`touchstone_sdk.models.chat` forwards model requests through the trusted gateway using the attempt's scoped credential and the pinned model. Its keyword arguments follow the chat completion request body. A gateway URL, model and scoped credential are provided by the execution platform. The SDK includes model-call timings and statuses in the Agent's observations without attaching prompts, completions or credentials.

## Runner checks

Use Linux with Python 3.12 and install from the repository root before running the tests. Several checks use Linux-only subprocess and directory file descriptor behavior.

```sh
python -m pip install './runner[optimizer]'
python -m unittest discover -s runner/tests -v
```
