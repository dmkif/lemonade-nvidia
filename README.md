# lemonade-nvidia

Thin layer over [`ghcr.io/lemonade-sdk/lemonade-server`](https://github.com/lemonade-sdk/lemonade)
that adds `libegl1` and `libxext6`. NVIDIA's Vulkan ICD (injected by nvidia-container-toolkit)
needs both inside the container; the upstream image ships neither, so Lemonade's Vulkan backend
only sees `llvmpipe`.

Used on the k3s GPU worker `apps-04` (GTX 1080 Ti, Pascal: CUDA backend needs Turing+, so Vulkan)
in [`dmkif/k3s-gitops`](https://github.com/dmkif/k3s-gitops), Feature 008.

- Tags: `v<lemonade-version>-dmkif.<n>` (git tag → image tag), plus `sha-<short>`.
- Base image pinned by digest in `Dockerfile`; Renovate proposes updates.
- Remove once upstream ships `libegl1` and `libxext6`.

## ace-server-lowvram.sh

Wrapper around Lemonade's `ace-server` that removes `--keep-loaded`, so ACE-Step vocals fit on
11 GB GPUs (LM and DiT no longer stay resident together). Use it via
`"acestep": {"vulkan_bin": "/opt/lemonade/ace-server-lowvram.sh"}` in `config.json`.

## lemonade-guard (guard/)

Go reverse proxy (standard library only) that runs as a sidecar from the same image
(`/opt/lemonade/guard`, config JSON via `-config`). Allowlist for the gateway, VRAM-budget admission
(batch jobs such as music own the GPU; idle models are unloaded LRU-first), idle unload, one self-healing
retry after a 5xx, asynchronous music jobs (`/guard/jobs/audio`), start-up sync of backends and
models, `/guard/status` (including `busy`: admitted, waiting, queued and running work), `/metrics`, `/guard/drain`. Contract and design:
`specs/008-apps-gpu-worker-lemonade/contracts/guard-api.md` in dmkif/k3s-gitops.
The build runs `go vet` and `go test`.

## lemonade-wake (waker/)

Small Go reverse proxy (standard library only, own image `ghcr.io/dmkif/lemonade-waker`, built from
`Dockerfile.waker`) that runs on the always-on nodes in front of the guard of the on-demand GPU host.
`/hold/...` wakes the host and waits until the guard is ready (for "local only" clients); `/fast/...`
answers 503 at once while the host is off and wakes it anyway (the gateway falls back to the cloud).
Only inference requests count as demand; `GET /v1/models` is served from a cache while the host is off.
After an idle period, with nothing running in the guard (`/guard/status` `busy`), it asks Home Assistant
by webhook to shut the host down. Operator switches (hold, lock) live in a ConfigMap. Contract and design:
`specs/010-on-demand-gpu-power/` in dmkif/k3s-gitops. The build runs `go vet` and `go test -race`.
