"""Optional ML-stack smoke tests (`transformers` AutoConfig/AutoTokenizer,
`datasets.load_dataset`).  Marked ``ml``; skipped unless the ``ml`` extra is
installed.  No torch / no forward pass on purpose.
"""

from __future__ import annotations

import importlib.util
import os

import pytest


MODEL = "acme/tiny-model"
DATASET = "acme/tiny-data"

HAVE_TRANSFORMERS = importlib.util.find_spec("transformers") is not None
HAVE_DATASETS = importlib.util.find_spec("datasets") is not None

try:
    from importlib.metadata import version as _version

    HUB_MAJOR = int(_version("huggingface_hub").split(".")[0])
except Exception:  # pragma: no cover
    HUB_MAJOR = 0

pytestmark = [
    pytest.mark.ml,
    pytest.mark.skipif(
        not (HAVE_TRANSFORMERS and HAVE_DATASETS),
        reason="install the ml extra: `uv run --project tests/compat --extra ml pytest ...`",
    ),
    # The pinned transformers/datasets need huggingface_hub 2.x.
    pytest.mark.skipif(HUB_MAJOR < 2, reason="ml stack requires huggingface_hub>=2"),
]


# --------------------------------------------------------------------------- #
# transformers: config + tokenizer only (no weights, no torch)
# --------------------------------------------------------------------------- #


def test_auto_config(melt, tmp_path):
    from transformers import AutoConfig

    config = AutoConfig.from_pretrained(MODEL, cache_dir=str(tmp_path / "hf"))
    assert config.model_type == "bert"
    assert config.hidden_size == 32
    assert config.num_hidden_layers == 2
    assert config.vocab_size == 128
    assert config.architectures == ["BertForSequenceClassification"]


def test_auto_tokenizer(melt, tmp_path):
    from transformers import AutoTokenizer

    tokenizer = AutoTokenizer.from_pretrained(MODEL, cache_dir=str(tmp_path / "hf"))
    assert tokenizer.vocab_size == 128
    assert tokenizer.cls_token == "[CLS]"
    assert tokenizer.sep_token == "[SEP]"
    encoded = tokenizer("meltingface fixture", return_tensors=None)
    ids = encoded["input_ids"]
    assert ids[0] == tokenizer.cls_token_id
    assert ids[-1] == tokenizer.sep_token_id


def test_auto_config_respects_env_endpoint(melt):
    """AutoConfig without cache_dir goes through HF_ENDPOINT/constants patching."""
    from transformers import AutoConfig

    config = AutoConfig.from_pretrained(MODEL)
    assert config.model_type == "bert"


# --------------------------------------------------------------------------- #
# datasets: file-based loading through the hub client
# --------------------------------------------------------------------------- #


def test_load_dataset_explicit_data_files(melt, tmp_path):
    from datasets import load_dataset

    cache = str(tmp_path / "ds")
    csv_ds = load_dataset(
        DATASET, data_files="data/train.csv", cache_dir=cache
    )
    split = csv_ds[next(iter(csv_ds.keys()))]
    assert split.num_rows == 30
    assert {"label", "text"}.issubset(set(split.column_names))

    jsonl_ds = load_dataset(
        DATASET, data_files="data/test.jsonl", cache_dir=cache
    )
    split = jsonl_ds[next(iter(jsonl_ds.keys()))]
    assert split.num_rows == 10
    assert {"label", "text"}.issubset(set(split.column_names))


def test_load_dataset_repo_auto_inference(melt, tmp_path):
    """Direct `load_dataset("ns/name")` (M1 acceptance wording).

    The fixture mixes csv and jsonl in ``data/``; older `datasets` releases
    refuse to infer a builder for mixed extensions.  Skip only on that client
    limitation, never on a server error.
    """
    from datasets import load_dataset

    try:
        ds = load_dataset(DATASET, cache_dir=str(tmp_path / "ds"))
    except Exception as exc:  # noqa: BLE001 - classified below
        message = str(exc)
        if "Couldn't infer" in message or "multiple" in message.lower():
            pytest.skip(
                "datasets cannot infer a builder for a mixed csv/jsonl fixture: "
                + message.splitlines()[0]
            )
        raise
    assert set(ds.keys()) >= {"train", "test"}
    assert ds["train"].num_rows == 30


def test_load_dataset_env_endpoint(melt):
    """load_dataset without explicit endpoint, relying on HF_ENDPOINT/constants."""
    from datasets import load_dataset

    assert os.environ.get("HF_ENDPOINT") == melt.endpoint
    ds = load_dataset(
        DATASET, data_files="data/train.csv"
    )
    split = ds[next(iter(ds.keys()))]
    assert split.num_rows == 30
