# christop site hotfix overlays

These files are versioned, read-only runtime overlays on top of the official
`spark-ds41f:o1215` image (built from the pinned official 1214 source with the
official image SHA and source-tree labels unchanged). `scripts/site_serve.py`
mounts each listed file over the matching path inside the container before the
image positional argument in the rendered `docker run` command. The image itself
is not modified or retagged.

## vllm/tokenizers/deepseek_v41.py

- Image source path: `/opt/spark-ds41f/candidate/vllm/vllm/tokenizers/deepseek_v41.py`
- Original image file SHA-256: `9581791f885df191a1b6aad488c3c55da4e93570fc26b7afd262479da61d2c35`
- Patched file SHA-256: `72921c077ce4cd40465698119cbfaeea26ffd824a9e471347c3c68748df80d5b`
- Defect: seam patch `0009` of the official 1214 image routed assistant tool-call
  `arguments` through `self.assistant_pattern`, keeping vision grounding tokens
  such as `<｜ref｜>` as special tokens in tool arguments. The pinned vLLM gate
  `tests/tokenizers_/test_deepseek_v41.py::test_reserved_tokens_in_text_are_plain_text`
  requires grounding tokens to stay special only in assistant `content` /
  `reasoning_content`; tool-call names and arguments are plain text for every
  reservation token.
- Change: use the general `self.pattern` for both direct and nested `function.arguments`;
  leave assistant content/reasoning on `self.assistant_pattern`.
- Regression evidence: in-image release test chunk 002 failed 3 cases
  (`<｜ref｜>` in `arguments`, `arguments_key`, `double_encoded`). With this file
  mounted over the official image, the non-deselected reserved-token matrix is
  `30 passed, 104 deselected`. `scripts/site_serve.py` adds the mount and
  `tests/test_site_serve.py` locks its read-only placement before the image tag.
