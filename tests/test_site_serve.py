"""The parent's business parameters, mapped onto christop's own serve argv.

These are the contract tests the deployment plan's "RED before GREEN" steps run:
each one fails on the recipe's raw argv (32 streams, 16.5 GiB pool, no
``--default-chat-template-kwargs``) and passes once ``scripts/site_serve.py``
maps ``common``/``engines.<target>`` onto the native vLLM flags.
"""

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import recipe  # noqa: E402
import site_serve  # noqa: E402

PROFILE = "config/site-tp4-ring.json"
MODEL = json.loads((ROOT / "state/config.json").read_text())


def rendered(argv):
    return recipe.resolve(json.loads((ROOT / "config/cluster.json").read_text()), "tp4-ring")


def params(**overrides):
    values = {
        "DS41F_MAX_NUM_SEQS": "6",
        "DS41F_MAX_MODEL_LEN": "1048576",
        "DS41F_MAX_NEW_TOKENS": "65536",
        "DS41F_THINKING_TOKEN_BUDGET": "32768",
        "DS41F_MAX_NUM_BATCHED_TOKENS": "16384",
        "DS41F_NUM_SPECULATIVE_TOKENS": "5",
        "DS41F_MAX_IMAGES_PER_REQUEST": "67",
        "DS41F_DEFAULT_ENABLE_THINKING": "false",
        "DS41F_REASONING_EFFORT": "50",
        "MODEL_DIR": "/opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1214",
        "MODEL_CONTAINER_PATH": "/models/DeepSeek-V4.1-Flash-1214",
        "IMAGE": "spark-ds41f:1214",
        "API_KEY": "deepseek",
        "PORT": "8888",
        "_site": {},
    }
    values.update(overrides)
    return values


def value(argv, flag):
    return argv[argv.index(flag) + 1]


class SiteServeTest(unittest.TestCase):
    def setUp(self):
        self.base = [
            "docker", "run", "-d", "--volume", "/old/hub:/hub:ro",
            "spark-ds41f:1214", *rendered(None)["serve_args"],
        ]

    def test_parent_model_path_replaces_the_recipe_hub_snapshot(self):
        argv = site_serve.render(self.base, params(), MODEL)
        image_at = argv.index("spark-ds41f:1214")
        self.assertEqual(argv[image_at + 1], "/models/DeepSeek-V4.1-Flash-1214")
        self.assertIn(
            "/opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1214:"
            "/models/DeepSeek-V4.1-Flash-1214:ro",
            argv,
        )
        self.assertNotIn("/old/hub:/hub:ro", argv)

    def test_each_checkpoint_gets_its_own_container_path(self):
        previous = params(
            MODEL_DIR="/opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1017",
            MODEL_CONTAINER_PATH="/models/DeepSeek-V4.1-Flash-1017")
        argv = site_serve.render(self.base, previous, MODEL)
        image_at = argv.index("spark-ds41f:1214")
        self.assertEqual(argv[image_at + 1], "/models/DeepSeek-V4.1-Flash-1017")
        self.assertIn(
            "/opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1017:"
            "/models/DeepSeek-V4.1-Flash-1017:ro",
            argv,
        )

    def test_parent_selected_self_built_image_replaces_rendered_release_tag(self):
        argv = site_serve.render(self.base, params(IMAGE="spark-ds41f:o1215"), MODEL)
        self.assertEqual(argv.count("spark-ds41f:o1215"), 1)
        self.assertNotIn("spark-ds41f:1214", argv)
        image_at = argv.index("spark-ds41f:o1215")
        self.assertEqual(argv[image_at + 1], "/models/DeepSeek-V4.1-Flash-1214")
        self.assertEqual(self.base[5], "spark-ds41f:1214")

    def test_foreign_image_repository_is_still_rejected(self):
        with self.assertRaises(site_serve.ParameterError):
            site_serve.render(self.base, params(IMAGE="other/image:1215"), MODEL)

    def test_site_tokenizer_hotfix_overrides_the_official_image_file_read_only(self):
        argv = site_serve.render(self.base, params(IMAGE="spark-ds41f:o1215"), MODEL)
        mount = (
            f"{ROOT}/site_patches/vllm/tokenizers/deepseek_v41.py:"
            "/opt/spark-ds41f/candidate/vllm/vllm/tokenizers/deepseek_v41.py:ro"
        )
        self.assertIn(mount, argv)
        self.assertEqual(argv[argv.index(mount) - 1], "--volume")
        self.assertLess(argv.index(mount), argv.index("spark-ds41f:o1215"))

    def test_six_streams_get_the_computed_pool_and_derived_rows(self):
        argv = site_serve.render(self.base, params(), MODEL)
        self.assertEqual(value(argv, "--max-num-seqs"), "6")
        self.assertEqual(value(argv, "--kv-cache-memory-bytes"), "6533995520")
        self.assertEqual(value(argv, "--max-cudagraph-capture-size"), "36")
        self.assertEqual(value(argv, "--long-prefill-token-threshold"), "16348")
        self.assertEqual(json.loads(value(argv, "--compilation-config"))["cudagraph_capture_sizes"],
                         recipe.capture_sizes(36))

    def test_six_streams_reduce_the_gpu_admission_guard_with_the_smaller_kv_pool(self):
        """vLLM checks free memory against gpu_memory_utilization even with explicit KV.

        Keep its startup budget equal to the upstream recipe budget minus the KV
        bytes returned to the host.  The official 0.82 guard (102.73 GiB) rejects
        all four nodes while q4 is online; the six-stream guard must fit their
        measured 95.04..97.01 GiB free without changing the actual KV allocation.
        """
        argv = site_serve.render(self.base, params(), MODEL)
        self.assertEqual(value(self.base, "--gpu-memory-utilization"), "0.82")
        self.assertEqual(value(argv, "--gpu-memory-utilization"), "0.7368")
        self.assertEqual(value(argv, "--kv-cache-memory-bytes"), "6533995520")
        self.assertEqual(value(argv, "--max-num-seqs"), "6")
        budget_gib = 125.29 * float(value(argv, "--gpu-memory-utilization"))
        self.assertLessEqual(budget_gib, 95.04)
        self.assertGreater(budget_gib, 95.04 - 3.0)

    def test_full_upstream_pool_keeps_the_recipe_gpu_admission_guard(self):
        argv = site_serve.render(self.base, params(DS41F_MAX_NUM_SEQS="32"), MODEL)
        self.assertEqual(value(argv, "--kv-cache-memory-bytes"), "17716740096")
        self.assertEqual(value(argv, "--gpu-memory-utilization"), "0.82")

    def test_invalid_upstream_gpu_admission_guard_is_refused(self):
        base = list(self.base)
        base[base.index("--gpu-memory-utilization") + 1] = "not-a-fraction"
        with self.assertRaisesRegex(site_serve.ParameterError, "--gpu-memory-utilization"):
            site_serve.render(base, params(), MODEL)

    def test_business_limits_reach_the_native_flags(self):
        argv = site_serve.render(self.base, params(), MODEL)
        self.assertEqual(value(argv, "--max-model-len"), "1048576")
        self.assertEqual(value(argv, "--max-num-batched-tokens"), "16384")
        self.assertEqual(value(argv, "--limit-mm-per-prompt"), '{"image":67}')
        generation = json.loads(value(argv, "--override-generation-config"))
        self.assertEqual(generation["max_new_tokens"], 65536)
        self.assertEqual(generation["thinking_token_budget"], 32768)
        template = json.loads(value(argv, "--default-chat-template-kwargs"))
        self.assertIs(template["enable_thinking"], False)
        self.assertEqual(template["reasoning_effort"], 50)
        self.assertEqual(value(argv, "--api-key"), "deepseek")

    def test_server_enables_repetition_detection_by_default(self):
        """The 1214 image ships the detector opt-in (max_pattern_size=0).

        The serving site must turn it on for stock and GLP/weightless requests
        unless the client explicitly supplies its own repetition_detection.
        """
        argv = site_serve.render(self.base, params(), MODEL)
        generation = json.loads(value(argv, "--override-generation-config"))
        self.assertEqual(
            generation["repetition_detection"],
            {"max_pattern_size": 64, "min_pattern_size": 5, "min_count": 3},
        )
        self.assertEqual(generation["max_new_tokens"], 65536)
        self.assertEqual(generation["thinking_token_budget"], 32768)

    def test_existing_repetition_detection_override_is_not_clobbered(self):
        explicit = {
            "temperature": 1.0,
            "top_p": 1.0,
            "repetition_detection": {"max_pattern_size": 0, "min_pattern_size": 0, "min_count": 0},
        }
        base = list(self.base)
        at = base.index("--override-generation-config")
        base[at + 1] = json.dumps(explicit)
        argv = site_serve.render(base, params(), MODEL)
        generation = json.loads(value(argv, "--override-generation-config"))
        self.assertEqual(generation["repetition_detection"]["max_pattern_size"], 0)
        self.assertEqual(generation["max_new_tokens"], 65536)

    def test_default_glp_serves_stock_and_weightless(self):
        import spark_ds41f as spark

        cluster = rendered(None)
        node = {
            "name": "spark-a",
            "rank": 0,
            "head": True,
            "management_ip": "192.168.2.180",
            "control_ip": "192.168.2.180",
        }
        argv = site_serve.render(
            spark.rendered_docker_command(cluster, node),
            params(),
            MODEL,
        )
        names_at = argv.index("--served-model-name") + 1
        self.assertEqual(
            argv[names_at:names_at + 2],
            ["deepseek-v4.1-flash", "deepseek-v4.1-flash-weightless"],
        )
        env = {
            argv[i + 1].split("=", 1)[0]: argv[i + 1].split("=", 1)[1]
            for i, token in enumerate(argv[:-1])
            if token == "--env"
        }
        self.assertEqual(env["WEIGHTLESS_STEER_ALPHA"], "0.65")
        self.assertEqual(env["WEIGHTLESS_STEER_MODEL"], "deepseek-v4.1-flash-weightless")
        self.assertEqual(env["WEIGHTLESS_STEER_PATH"], "/glp/vector.gguf")
        self.assertIn(
            "Mike7jaz--DeepSeek-V4.1-Flash-1214-abliterated-cyber-GLP-27-L11-37-a0.65",
            " ".join(argv),
        )

    def test_thirty_two_streams_keep_the_upstream_pool(self):
        argv = site_serve.render(self.base, params(DS41F_MAX_NUM_SEQS="32"), MODEL)
        self.assertEqual(value(argv, "--kv-cache-memory-bytes"), "17716740096")
        self.assertEqual(value(argv, "--max-cudagraph-capture-size"), "192")

    def test_the_parent_port_reaches_the_argv_not_the_recipe_default(self):
        """The parent registers christop on the site's single API port (``config.yaml``
        ``engines.christop.api_url`` -> 8888) and ``start.sh`` polls it. The site
        profile no longer carries a port, so the only source is the parent's ``PORT``."""
        profile = json.loads((ROOT / PROFILE).read_text())
        self.assertNotIn("--port", profile.get("serve_options") or {})
        self.assertEqual(value(self.base, "--port"), "8000")
        self.assertEqual(value(site_serve.render(self.base, params(), MODEL), "--port"), "8888")
        self.assertEqual(
            value(site_serve.render(self.base, params(PORT="9000"), MODEL), "--port"), "9000")

    def test_a_missing_or_invalid_port_is_refused(self):
        with self.assertRaisesRegex(site_serve.ParameterError, "PORT"):
            site_serve.business_params({**params(), "PORT": ""})
        with self.assertRaisesRegex(site_serve.ParameterError, "PORT must be 1..65535"):
            site_serve.business_params({**params(), "PORT": "0"})

    def test_bad_business_values_are_refused(self):
        cases = {
            "DS41F_MAX_NUM_SEQS": "0",
            "DS41F_THINKING_TOKEN_BUDGET": "65536",
            "DS41F_DEFAULT_ENABLE_THINKING": "maybe",
            "DS41F_REASONING_EFFORT": "101",
            "DS41F_NUM_SPECULATIVE_TOKENS": "x",
        }
        for key, raw in cases.items():
            with self.subTest(key=key), self.assertRaises(site_serve.ParameterError):
                site_serve.render(self.base, params(**{key: raw}), MODEL)

    def test_site_environment_overrides_the_recipe_defaults(self):
        """The recipe carries the upstream socket interface; the parent derives
        this site's /24 and empty socket selection, and they must win."""
        argv = site_serve.apply_site_environment([
            "docker", "run", "-d", "--env", "GLOO_SOCKET_IFNAME=enP7s7",
            "--env", "TP_SOCKET_IFNAME=enP7s7", "--env", "NCCL_SOCKET_IFNAME=enP7s7",
            "--env", "NCCL_IB_SUBNET_PREFIX_LEN=24", "--env", "NCCL_IB_GID_INDEX=3",
            "--env", "VLLM_HOST_IP=192.168.2.180", "spark-ds41f:1214",
        ], {
            "GLOO_SOCKET_IFNAME": "",
            "TP_SOCKET_IFNAME": "",
            "NCCL_SOCKET_IFNAME": "",
            "NCCL_IB_SUBNET_PREFIX_LEN": "24",
            "NCCL_IB_GID_INDEX": "3",
        })
        env = {argv[i + 1].split("=", 1)[0]: argv[i + 1].split("=", 1)[1]
               for i, token in enumerate(argv[:-1]) if token == "--env"}
        self.assertEqual(env["NCCL_IB_SUBNET_PREFIX_LEN"], "24")
        self.assertEqual(env["GLOO_SOCKET_IFNAME"], "")
        self.assertEqual(env["TP_SOCKET_IFNAME"], "")
        self.assertEqual(env["NCCL_SOCKET_IFNAME"], "")
        self.assertEqual(env["VLLM_HOST_IP"], "192.168.2.180")

    def test_site_environment_injects_parent_gid_removed_from_the_1214_recipe(self):
        argv = site_serve.apply_site_environment([
            "docker", "run", "-d", "--env", "GLOO_SOCKET_IFNAME=enP7s7",
            "--env", "NCCL_IB_SUBNET_PREFIX_LEN=24",
            "--volume", "/models:/models:ro", "spark-ds41f:1214",
            "--max-num-seqs", "32",
        ], {
            "GLOO_SOCKET_IFNAME": "",
            "NCCL_IB_SUBNET_PREFIX_LEN": "24",
            "NCCL_IB_GID_INDEX": "3",
        })
        env = {argv[i + 1].split("=", 1)[0]: argv[i + 1].split("=", 1)[1]
               for i, token in enumerate(argv[:-1]) if token == "--env"}
        self.assertEqual(env["NCCL_IB_GID_INDEX"], "3")
        self.assertEqual(argv.count("--env"), 3)
        self.assertLess(argv.index("NCCL_IB_GID_INDEX=3"), argv.index("spark-ds41f:1214"))
        self.assertEqual(argv[-2:], ["--max-num-seqs", "32"])

    def test_missing_managed_key_is_named(self):
        with self.assertRaisesRegex(site_serve.ParameterError, "DS41F_MAX_NUM_SEQS"):
            site_serve.business_params({"API_KEY": "deepseek"})


if __name__ == "__main__":
    unittest.main()
