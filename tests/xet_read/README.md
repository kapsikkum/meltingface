# Opt-in native Xet download regressions

These explicit targets do not change the `tests/compat/run.sh` gate. Use a built
`melt`, Git and git-lfs from the dev shell. The pinned wheel is real, not mocked.

```sh
export MELT_BIN=/absolute/path/to/melt
uv run --no-project --isolated --with pytest --with requests \
  --with 'huggingface_hub==2.8.0' --with 'hf_xet==1.8.2' \
  python -m pytest -p no:huggingface_hub -v tests/xet_read/native_reads.py
```

The native test checks Xet upload receipts, actual `hf_hub_download` without HTTP
fallback, partial Xet streams resumed at a saved unaligned offset, exact signed
fetch ranges, pinned revisions and outstanding grants across restart, live
revocation/visibility, cross-repo and private access, and ordinary HTTP/LFS
fallback including imported Git/LFS objects. The 1.8.2 wheel does not expose
automatic on-disk resume options; the test explicitly reopens a native stream
at the saved offset instead.

Run the separate large-file lane on Linux with enough free scratch disk (at
least five times the payload). The payload is generated locally. It defaults to
1 GiB; only the read phase is RSS sampled, after the server restarts. Set
`MELT_XET_LARGE_BYTES` for a larger run; for example `54000000000` crosses the
client's 50 GB plain-HTTP cap.

```sh
uv run --no-project --isolated --with pytest --with requests \
  --with 'huggingface_hub==2.8.0' --with 'hf_xet==1.8.2' \
  python -m pytest -p no:huggingface_hub -sv tests/xet_read/large_reads.py
```
