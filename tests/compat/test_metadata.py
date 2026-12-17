"""M1: repo metadata endpoints via HfApi (info, tree, paths, refs, commits, search)."""

from __future__ import annotations


import harness

MODEL = "acme/tiny-model"
DATASET = "acme/tiny-data"
LEGACY = "tinygpt"


def names_of(siblings) -> set[str]:
    return {harness.sibling_name(sibling) for sibling in siblings}


def refs_by_name(refs) -> dict[str, str]:
    return {ref.name: ref.target_commit for ref in refs}


# --------------------------------------------------------------------------- #
# model_info
# --------------------------------------------------------------------------- #


def test_model_info_default_branch(melt, api):
    info = api.model_info(MODEL)
    assert info.id == MODEL
    assert info.sha == melt.revision(MODEL, "main")
    assert info.private is False
    assert info.author == "acme"
    assert names_of(info.siblings) == set(melt.files(MODEL))


def test_model_info_card_data_and_tags(melt, api):
    info = api.model_info(MODEL)
    card = info.cardData or {}
    assert card.get("license") == "mit"
    assert card.get("pipeline_tag") == "text-classification"
    assert card.get("library_name") == "transformers"
    assert "test" in info.tags
    assert "meltingface" in info.tags
    assert info.pipeline_tag == "text-classification"
    assert info.library_name == "transformers"


def test_model_info_by_tag(melt, api):
    info = api.model_info(MODEL, revision="v1")
    assert info.sha == melt.revision(MODEL, "v1")
    assert "feature_notes.md" not in names_of(info.siblings)


def test_model_info_files_metadata(melt, api):
    info = api.model_info(MODEL, files_metadata=True)
    siblings = {harness.sibling_name(s): s for s in info.siblings}
    expected = melt.files(MODEL)

    for name, meta in expected.items():
        sibling = siblings[name]
        got = harness.lfs_info(sibling)
        if meta["lfs"]:
            # lfs metadata must carry the real content sha256 and size
            assert got == (meta["sha256"], meta["size"]), name
        else:
            assert got is None, name
            assert sibling.size == meta["size"], name

    lfs_sibling = siblings["model.safetensors"]
    assert harness.lfs_info(lfs_sibling)[0] == expected["model.safetensors"]["sha256"]


def test_dataset_info(melt, api):
    info = api.dataset_info(DATASET)
    assert info.id == DATASET
    assert info.sha == melt.revision(DATASET, "main")
    assert names_of(info.siblings) == set(melt.files(DATASET))
    card = info.cardData or {}
    assert card.get("license") == "mit"
    assert "test" in info.tags
    assert "meltingface" in info.tags


def test_dataset_info_files_metadata(melt, api):
    info = api.dataset_info(DATASET, files_metadata=True)
    siblings = {harness.sibling_name(s): s for s in info.siblings}
    meta = melt.file(DATASET, "data/blob.bin")
    assert harness.lfs_info(siblings["data/blob.bin"]) == (meta["sha256"], meta["size"])


def test_legacy_model_info(melt, api):
    info = api.model_info(LEGACY)
    assert info.sha == melt.revision(LEGACY, "main")
    assert names_of(info.siblings) == set(melt.files(LEGACY))


# --------------------------------------------------------------------------- #
# listings
# --------------------------------------------------------------------------- #


def test_list_repo_files(melt, api):
    assert set(api.list_repo_files(MODEL)) == set(melt.files(MODEL))
    assert set(api.list_repo_files(MODEL, revision="v1")) == set(
        melt.files(MODEL, "v1")
    )
    assert set(api.list_repo_files(DATASET, repo_type="dataset")) == set(
        melt.files(DATASET)
    )


def test_list_repo_tree_recursive(melt, api):
    items = list(api.list_repo_tree(MODEL, recursive=True))
    files = {harness.item_path(i): i for i in items if not harness.is_folder(i)}
    folders = {harness.item_path(i) for i in items if harness.is_folder(i)}

    expected = melt.files(MODEL)
    assert set(files) == set(expected)
    assert folders == {"nested", "nested/dir"}
    for name, meta in expected.items():
        assert harness.item_size(files[name]) == meta["size"], name
    lfs = harness.lfs_info(files["model.safetensors"])
    assert lfs == (
        expected["model.safetensors"]["sha256"],
        expected["model.safetensors"]["size"],
    )


def test_list_repo_tree_non_recursive_root(melt, api):
    items = list(api.list_repo_tree(MODEL))
    top = {harness.item_path(i) for i in items}
    assert top == {
        ".gitattributes",
        "README.md",
        "config.json",
        "model.safetensors",
        "nested",
        "special_tokens_map.json",
        "tokenizer_config.json",
        "vocab.txt",
    }
    folder = [i for i in items if harness.is_folder(i)]
    assert [harness.item_path(i) for i in folder] == ["nested"]


def test_list_repo_tree_with_path(melt, api):
    items = list(api.list_repo_tree(MODEL, path_in_repo="nested"))
    assert [(harness.item_path(i), harness.is_folder(i)) for i in items] == [
        ("nested/dir", True)
    ]
    deeper = list(api.list_repo_tree(MODEL, path_in_repo="nested/dir"))
    assert [(harness.item_path(i), harness.is_folder(i)) for i in deeper] == [
        ("nested/dir/file.txt", False)
    ]


def test_list_repo_tree_dataset(melt, api):
    items = list(api.list_repo_tree(DATASET, repo_type="dataset", recursive=True))
    paths = {harness.item_path(i) for i in items if not harness.is_folder(i)}
    assert paths == set(melt.files(DATASET))


# --------------------------------------------------------------------------- #
# paths-info / existence
# --------------------------------------------------------------------------- #


def test_get_paths_info(melt, api):
    info = api.get_paths_info(MODEL, ["config.json", "nested"])
    assert len(info) == 2
    file_entry, folder_entry = info
    assert harness.item_path(file_entry) == "config.json"
    assert not harness.is_folder(file_entry)
    assert harness.item_size(file_entry) == melt.file(MODEL, "config.json")["size"]
    assert harness.item_path(folder_entry) == "nested"
    assert harness.is_folder(folder_entry)


def test_get_paths_info_lfs(melt, api):
    (entry,) = api.get_paths_info(MODEL, ["model.safetensors"])
    meta = melt.file(MODEL, "model.safetensors")
    assert harness.lfs_info(entry) == (meta["sha256"], meta["size"])


def test_file_exists(melt, api):
    assert api.file_exists(MODEL, "config.json") is True
    assert api.file_exists(MODEL, "nested/dir/file.txt") is True
    assert api.file_exists(MODEL, "does-not-exist.bin") is False
    assert api.file_exists(DATASET, "data/train.csv", repo_type="dataset") is True


def test_repo_exists(melt, api):
    assert api.repo_exists(MODEL) is True
    assert api.repo_exists(DATASET, repo_type="dataset") is True
    assert api.repo_exists(LEGACY) is True
    assert api.repo_exists("acme/not-a-repo") is False


# --------------------------------------------------------------------------- #
# refs / commits
# --------------------------------------------------------------------------- #


def test_list_repo_refs(melt, api):
    refs = api.list_repo_refs(MODEL)
    branches = refs_by_name(refs.branches)
    tags = refs_by_name(refs.tags)
    assert set(branches) == {"main", "dev/feature"}
    assert branches["main"] == melt.revision(MODEL, "main")
    assert branches["dev/feature"] == melt.revision(MODEL, "dev/feature")
    assert set(tags) == {"v1"}
    assert tags["v1"] == melt.revision(MODEL, "v1")


def test_list_repo_commits(melt, api):
    commits = api.list_repo_commits(MODEL)
    expected = melt.repo(MODEL)["commits"]["main"]
    assert [commit.commit_id for commit in commits] == expected
    assert all(commit.title for commit in commits)


def test_list_repo_commits_history_of_tag(melt, api):
    commits = api.list_repo_commits(MODEL, revision="v1")
    assert [c.commit_id for c in commits] == [melt.revision(MODEL, "v1")]


# --------------------------------------------------------------------------- #
# discovery
# --------------------------------------------------------------------------- #


def test_list_models_search(melt, api):
    ids = {m.id for m in api.list_models(search="tiny-model")}
    assert MODEL in ids


def test_list_models_author(melt, api):
    ids = {m.id for m in api.list_models(author="acme")}
    assert MODEL in ids
    # legacy single-segment repo has no namespace author
    assert LEGACY not in ids
