#!/usr/bin/env python3
"""Render the parent site's business parameters onto christop's own serve argv.

christop's ``bin/spark render`` produces the recipe/site profile's argv. The
parent ``spark/config.yaml`` owns the business limits at target scope:
``engines.christop.max_request``/``max_token``/``max_tokens``/
``max_num_batched_tokens``/``default_thinking``/``reasoning_effort``. These are
not vLLM flags of the same name, so this maps them to the native CLI values the
way the parent launcher does, without reading any other target's source or a
common business-limit fallback:

  max_request                 -> --max-num-seqs
  max_token                   -> --max-model-len
  max_tokens                  -> --override-generation-config.max_new_tokens
  thinking_token_budget       -> --override-generation-config.thinking_token_budget
  max_num_batched_tokens     -> --max-num-batched-tokens
  num_speculative_tokens     -> --speculative-config.num_speculative_tokens
  default_thinking            -> --default-chat-template-kwargs.enable_thinking
  reasoning_effort            -> --default-chat-template-kwargs.reasoning_effort
  max_images_per_request      -> --limit-mm-per-prompt.image
  api_key                     -> --api-key
  port                        -> --port
  MODEL_DIR / MODEL_CONTAINER_PATH -> the model bind mount and vLLM model path
  IMAGE                       -> the rendered container image (same repository,
                                 parent-selected build tag, e.g. self-built o1215)

The KV pool is derived, not copied: ``required_kv_cache_bytes`` gives the
smallest block-aligned pool for ``max_request`` concurrent requests at
``max_token`` each, so the configured streams keep the rest of the upstream
pool for the host. ``rows = max_num_seqs x (1 + drafts)`` drives the CUDA-graph
ladder and the long-prefill threshold.

Usage (stdin: one argv, whitespace-separated, as ``bin/spark render`` prints it):

    python3 scripts/site_serve.py < rendered-argv.txt

Parameters come from ``DS41F_*`` environment variables, which the parent
``deploy.sh`` writes through ``program.py query-managed-env``.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_FLOOR
import json
import os
import shlex
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import kv_capacity  # noqa: E402
import recipe  # noqa: E402


class ParameterError(ValueError):
    """A business parameter that cannot be rendered onto the argv."""


# vLLM also consults ``gpu_memory_utilization`` as an admission guard when the
# actual KV allocation is pinned by ``--kv-cache-memory-bytes``.  The recipe's
# 0.82 budgets the official tp4-ring pool on this GB10 usable memory (the total
# reported by vLLM's memory snapshot).  When the site replaces that pool with a
# smaller derived one, the KV bytes returned to the host must reduce the guard
# too; otherwise a six-stream site is rejected for memory it no longer uses.
GB10_USABLE_GPU_MEMORY_GIB = Decimal("125.29")
ADMISSION_UTILIZATION_QUANTUM = Decimal("0.0001")


def admission_gpu_memory_utilization(
    upstream_utilization: str,
    upstream_kv_bytes: int,
    site_kv_bytes: int,
) -> str:
    """Keep vLLM's startup guard equal to the recipe budget minus KV savings."""
    try:
        upstream = Decimal(upstream_utilization)
    except InvalidOperation as error:
        raise ParameterError(
            f"--gpu-memory-utilization must be a number, got {upstream_utilization!r}"
        ) from error
    if not upstream.is_finite() or not Decimal(0) < upstream <= Decimal(1):
        raise ParameterError(
            f"--gpu-memory-utilization must be in (0, 1], got {upstream_utilization!r}"
        )
    saved_bytes = max(0, upstream_kv_bytes - site_kv_bytes)
    if saved_bytes == 0:
        return upstream_utilization
    total_bytes = GB10_USABLE_GPU_MEMORY_GIB * (1 << 30)
    adjusted = upstream - Decimal(saved_bytes) / total_bytes
    if adjusted <= 0:
        raise ParameterError(
            "site KV pool exceeds the upstream GPU memory budget by more than "
            "the available GPU memory"
        )
    # Round the fraction down: this is a startup admission guard, so the
    # rendered budget never exceeds the upstream budget minus actual KV savings.
    return format(
        adjusted.quantize(ADMISSION_UTILIZATION_QUANTUM, rounding=ROUND_FLOOR), "f"
    )


def _positive(name: str, raw: str) -> int:
    text = (raw or "").strip()
    if not text.isdigit() or int(text) < 1:
        raise ParameterError(f"{name} must be a positive integer, got {raw!r}")
    return int(text)


def _json_object(name: str, raw: str) -> dict:
    try:
        value = json.loads(raw or "{}")
    except json.JSONDecodeError as error:
        raise ParameterError(f"{name} is not valid JSON: {error}") from error
    if not isinstance(value, dict):
        raise ParameterError(f"{name} must be a JSON object")
    return value


# The parent derives these from common.ring (incl. ring.nodes.*.lan_ip) and writes them
# into the managed env. The recipe carries the upstream profile's values (a /24
# cable network, the upstream socket interface), so the site's values replace
# them here; the launcher must not depend on the recipe's defaults.
SITE_ENV_KEYS = (
    "GLOO_SOCKET_IFNAME",
    "TP_SOCKET_IFNAME",
    "NCCL_SOCKET_IFNAME",
    "NCCL_IB_SUBNET_PREFIX_LEN",
    "NCCL_IB_GID_INDEX",
)
MODEL_MOUNT_TARGETS = ("/models", "/blobs", "/hub")
# Built into the 1214 scheduler, but opt-in in the image (max_pattern_size=0).
# Site requests that do not bring their own repetition_detection inherit these
# limits: a pattern of 5..64 output tokens repeated 3 times stops that request
# with finished_reason="repetition" instead of allowing runaway degeneration.
# An explicit request-level repetition_detection (including max_pattern_size=0)
# still wins, so controlled measurements can opt out.
DEFAULT_REPETITION_DETECTION = {
    "max_pattern_size": 64,
    "min_pattern_size": 5,
    "min_count": 3,
}
# Read-only site hotfixes layered over the official 1214 image. The release
# image keeps its official source provenance; these versioned pure-Python files
# are mounted only by this site's launcher until the fix is available upstream.
SITE_FILE_OVERRIDES = (
    (
        ROOT / "site_patches/vllm/tokenizers/deepseek_v41.py",
        "/opt/spark-ds41f/candidate/vllm/vllm/tokenizers/deepseek_v41.py",
    ),
)


def apply_site_environment(argv: list[str], environ: dict[str, str]) -> list[str]:
    """Apply the ``--env KEY=VALUE`` entries the parent derives for this site.

    An explicitly exported empty value is meaningful: the parent uses it to
    clear the recipe's upstream interface defaults so the runtime can choose
    the management route from ``lan_ip``. Do not discard empty overrides.
    The 1214 recipe also dropped ``NCCL_IB_GID_INDEX`` from its template while
    the parent still derives GID index 3 from ``common.ring``; an override
    whose key is no longer in the rendered env must be inserted, not ignored.
    """
    overrides = {
        key: str(environ[key]).strip()
        for key in SITE_ENV_KEYS
        if key in environ
    }
    if not overrides:
        return list(argv)
    rendered = list(argv)
    seen: set[str] = set()
    last_env_end: int | None = None
    for index, token in enumerate(rendered):
        if token != "--env" or index + 1 >= len(rendered):
            continue
        entry = rendered[index + 1]
        key, separator, _ = entry.partition("=")
        if separator and key:
            last_env_end = index + 2
            if key in overrides:
                rendered[index + 1] = f"{key}={overrides[key]}"
                seen.add(key)
    missing = [key for key in SITE_ENV_KEYS if key in overrides and key not in seen]
    if missing:
        if last_env_end is None:
            raise ParameterError("rendered docker command has no --env entry to extend")
        additions: list[str] = []
        for key in missing:
            additions.extend(["--env", f"{key}={overrides[key]}"])
        rendered[last_env_end:last_env_end] = additions
    return rendered


def _value(argv: list[str], flag: str) -> str | None:
    if flag not in argv:
        return None
    at = argv.index(flag) + 1
    return argv[at] if at < len(argv) else None


def _set(argv: list[str], flag: str, value: str) -> list[str]:
    args = list(argv)
    if flag in args:
        at = args.index(flag) + 1
        if at >= len(args):
            raise ParameterError(f"{flag} has no value in the rendered argv")
        args[at] = value
    else:
        args.extend([flag, value])
    return args


def apply_model_mount(
    argv: list[str],
    host_model_dir: str,
    container_model_path: str,
    image: str,
) -> list[str]:
    """Use the parent-selected model directory and image instead of the recipe's defaults.

    The recipe/profile names the upstream release tag. A site that rebuilds that
    release without changing its binaries keeps the same repository and selects
    its own tag in the parent config; only such a same-repository tag may replace
    the rendered release tag. Foreign repositories and missing image positions
    remain hard errors.
    """
    host_model_dir = host_model_dir.rstrip("/")
    container_model_path = container_model_path.strip()
    image = image.strip()
    if not host_model_dir.startswith("/"):
        raise ParameterError(f"MODEL_DIR must be absolute, got {host_model_dir!r}")
    if not container_model_path.startswith("/"):
        raise ParameterError(
            f"MODEL_CONTAINER_PATH must be absolute, got {container_model_path!r}")
    try:
        image_at = argv.index(image)
    except ValueError as error:
        repository, separator, tag = image.rpartition(":")
        candidates = [
            index for index, token in enumerate(argv)
            if separator and repository and tag and "/" not in tag
            and token.startswith(repository + ":")
        ] if separator and repository and tag and "/" not in tag else []
        if len(candidates) != 1:
            raise ParameterError(
                f"IMAGE {image!r} is absent from the rendered docker command") from error
        image_at = candidates[0]
    if image_at + 1 >= len(argv):
        raise ParameterError("rendered docker command has no model argument after IMAGE")

    container_model_root = str(Path(container_model_path).parent)
    if container_model_root != "/models":
        raise ParameterError(
            "MODEL_CONTAINER_PATH must be /models/<model>, "
            f"got {container_model_path!r}")
    rendered = list(argv)
    rendered[image_at] = image
    rendered[image_at + 1] = container_model_path

    rebuilt: list[str] = []
    replaced = False
    index = 0
    while index < len(rendered):
        token = rendered[index]
        if token not in {"--volume", "-v"} or index + 1 >= len(rendered):
            rebuilt.append(token)
            index += 1
            continue
        spec = rendered[index + 1]
        parts = spec.split(":")
        target = parts[1] if len(parts) >= 2 else ""
        if target not in MODEL_MOUNT_TARGETS:
            rebuilt.extend([token, spec])
            index += 2
            continue
        if not replaced:
            rebuilt.extend([token, f"{host_model_dir}:{container_model_path}:ro"])
            replaced = True
        index += 2
    if not replaced:
        raise ParameterError("rendered docker command has no model mount to replace")
    return rebuilt


def apply_site_file_overrides(argv: list[str], image: str) -> list[str]:
    """Layer versioned site hotfix files read-only over the rendered image.

    The mounts must precede the image positional argument in the docker run
    command. Missing hotfix sources are a hard error: silently starting the
    unfixed image would reintroduce a known defect.
    """
    rendered = list(argv)
    for source, target in SITE_FILE_OVERRIDES:
        if not source.is_file():
            raise ParameterError(f"site hotfix source is missing: {source}")
        try:
            image_at = rendered.index(image)
        except ValueError as error:
            raise ParameterError(
                f"IMAGE {image!r} is absent while adding site hotfix mounts"
            ) from error
        rendered[image_at:image_at] = ["--volume", f"{source}:{target}:ro"]
    return rendered


def business_params(environ: dict[str, str]) -> dict[str, str]:
    """The DS41F_* keys the parent writes, validated."""
    required = (
        "MODEL_DIR",
        "MODEL_CONTAINER_PATH",
        "IMAGE",
        "DS41F_MAX_NUM_SEQS",
        "DS41F_MAX_MODEL_LEN",
        "DS41F_MAX_NEW_TOKENS",
        "DS41F_THINKING_TOKEN_BUDGET",
        "DS41F_MAX_NUM_BATCHED_TOKENS",
        "DS41F_NUM_SPECULATIVE_TOKENS",
        "DS41F_MAX_IMAGES_PER_REQUEST",
        "DS41F_DEFAULT_ENABLE_THINKING",
        "DS41F_REASONING_EFFORT",
        "PORT",
    )
    missing = [key for key in required if not (environ.get(key) or "").strip()]
    if missing:
        raise ParameterError("missing managed parameters: " + ", ".join(missing))
    params = {key: environ[key].strip() for key in required}
    params["API_KEY"] = (environ.get("API_KEY") or "").strip()
    port = params["PORT"]
    if not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ParameterError(f"PORT must be 1..65535, got {port!r}")
    # Preserve presence separately from the value: an explicitly exported empty
    # SITE_ENV_KEYS entry must override the recipe; an absent key must not.
    params["_site"] = {key: environ[key] for key in SITE_ENV_KEYS if key in environ}
    return params


def render(
    argv: list[str],
    params: dict[str, str],
    model_config: dict,
    *,
    upstream_kv_bytes: int | None = None,
) -> list[str]:
    """The served argv with the site's business limits applied."""
    streams = _positive("DS41F_MAX_NUM_SEQS", params["DS41F_MAX_NUM_SEQS"])
    length = _positive("DS41F_MAX_MODEL_LEN", params["DS41F_MAX_MODEL_LEN"])
    max_new = _positive("DS41F_MAX_NEW_TOKENS", params["DS41F_MAX_NEW_TOKENS"])
    budget = _positive("DS41F_THINKING_TOKEN_BUDGET", params["DS41F_THINKING_TOKEN_BUDGET"])
    batched = _positive("DS41F_MAX_NUM_BATCHED_TOKENS", params["DS41F_MAX_NUM_BATCHED_TOKENS"])
    drafts = _positive("DS41F_NUM_SPECULATIVE_TOKENS", params["DS41F_NUM_SPECULATIVE_TOKENS"])
    images = _positive("DS41F_MAX_IMAGES_PER_REQUEST", params["DS41F_MAX_IMAGES_PER_REQUEST"])
    if images > 999:
        raise ParameterError(f"DS41F_MAX_IMAGES_PER_REQUEST must be <= 999, got {images}")
    thinking = params["DS41F_DEFAULT_ENABLE_THINKING"].lower()
    if thinking not in {"true", "false"}:
        raise ParameterError(
            f"DS41F_DEFAULT_ENABLE_THINKING must be true/false, got {thinking!r}")
    effort_raw = params["DS41F_REASONING_EFFORT"]
    if effort_raw.isdigit() and 1 <= int(effort_raw) <= 100:
        effort: int | str = int(effort_raw)
    elif effort_raw in {"low", "medium", "high", "xhigh", "max"}:
        effort = effort_raw
    else:
        raise ParameterError(
            "DS41F_REASONING_EFFORT must be 1..100 or low/medium/high/xhigh/max, "
            f"got {effort_raw!r}")
    if max_new > length:
        raise ParameterError(f"max_new_tokens {max_new} exceeds max_model_len {length}")
    if budget >= max_new:
        raise ParameterError(
            f"thinking_token_budget {budget} must be below max_new_tokens {max_new}")

    rows = streams * (1 + drafts)
    threshold = batched - rows
    if threshold < 1:
        raise ParameterError(
            f"max_num_batched_tokens {batched} must exceed rows {rows}")

    block_size = _positive("--block-size", _value(argv, "--block-size") or "256")
    geometry = kv_capacity.geometry(
        model_config.get("text_config", model_config), block_size, drafts)
    if upstream_kv_bytes is None:
        upstream_kv_bytes = int(_value(argv, "--kv-cache-memory-bytes") or 0)
    if upstream_kv_bytes <= 0:
        raise ParameterError("--kv-cache-memory-bytes is missing from the rendered argv")
    sizing = {
        "max_model_len": length,
        "max_num_batched_tokens": batched,
        "max_num_seqs": streams,
        "kv_cache_memory_bytes": upstream_kv_bytes,
    }
    kv_bytes = kv_capacity.required_kv_cache_bytes(geometry, sizing, drafts, upstream_kv_bytes)
    upstream_utilization = _value(argv, "--gpu-memory-utilization")
    if upstream_utilization is None:
        raise ParameterError("--gpu-memory-utilization is missing from the rendered argv")
    admission_utilization = admission_gpu_memory_utilization(
        upstream_utilization, upstream_kv_bytes, kv_bytes
    )

    generation = _json_object(
        "--override-generation-config", _value(argv, "--override-generation-config") or "{}")
    generation["max_new_tokens"] = max_new
    generation["thinking_token_budget"] = budget
    generation.setdefault("repetition_detection", dict(DEFAULT_REPETITION_DETECTION))

    speculative = _json_object(
        "--speculative-config", _value(argv, "--speculative-config") or "{}")
    speculative["num_speculative_tokens"] = drafts

    compilation = _json_object(
        "--compilation-config", _value(argv, "--compilation-config") or "{}")
    compilation["cudagraph_capture_sizes"] = recipe.capture_sizes(rows)

    template = _json_object(
        "--default-chat-template-kwargs",
        _value(argv, "--default-chat-template-kwargs") or "{}")
    template["enable_thinking"] = thinking == "true"
    template["reasoning_effort"] = effort


    rendered = apply_site_environment(list(argv), params.get("_site", {}))
    rendered = apply_model_mount(
        rendered,
        params["MODEL_DIR"],
        params["MODEL_CONTAINER_PATH"],
        params["IMAGE"],
    )
    rendered = apply_site_file_overrides(rendered, params["IMAGE"])
    rendered = _set(rendered, "--max-model-len", str(length))
    rendered = _set(rendered, "--max-num-seqs", str(streams))
    rendered = _set(rendered, "--max-num-batched-tokens", str(batched))
    rendered = _set(rendered, "--kv-cache-memory-bytes", str(kv_bytes))
    rendered = _set(rendered, "--gpu-memory-utilization", admission_utilization)
    rendered = _set(rendered, "--max-cudagraph-capture-size", str(rows))
    rendered = _set(rendered, "--long-prefill-token-threshold", str(threshold))
    rendered = _set(rendered, "--limit-mm-per-prompt",
                     json.dumps({"image": images}, separators=(",", ":")))
    rendered = _set(rendered, "--override-generation-config",
                     json.dumps(generation, separators=(",", ":"), sort_keys=True))
    rendered = _set(rendered, "--speculative-config",
                     json.dumps(speculative, separators=(",", ":"), sort_keys=True))
    rendered = _set(rendered, "--compilation-config",
                     json.dumps(compilation, separators=(",", ":"), sort_keys=True))
    rendered = _set(rendered, "--default-chat-template-kwargs",
                     json.dumps(template, separators=(",", ":"), sort_keys=True))
    # The parent registers the site's single API port in ``config.yaml`` and
    # ``start.sh`` probes it; the recipe's upstream default (8000) must never be
    # what the container actually binds.
    rendered = _set(rendered, "--port", params["PORT"])
    if params.get("API_KEY"):
        if "--api-key" in rendered:
            rendered = _set(rendered, "--api-key", params["API_KEY"])
        else:
            rendered.extend(["--api-key", params["API_KEY"]])
    return rendered


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    raw = sys.stdin.read().strip()
    if not raw:
        raise SystemExit("site_serve: empty rendered argv on stdin")
    serve_argv = shlex.split(raw)
    model_path = ROOT / "state/config.json"
    if not model_path.is_file():
        raise SystemExit(f"site_serve: missing model geometry {model_path.relative_to(ROOT)}")
    model_config = json.loads(model_path.read_text(encoding="utf-8"))
    try:
        rendered = render(serve_argv, business_params(dict(os.environ)), model_config)
    except ParameterError as error:
        raise SystemExit(f"site_serve: {error}") from error
    print(shlex.join(rendered))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
