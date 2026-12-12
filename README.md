# model--archive

Downloading 50–700 GB open-weight models to a laptop just to re-upload them to cloud storage on home internet is painful. This repo skips your machine completely: GitHub Actions streams files directly from Hugging Face into your cloud remote (`requests` -> `rclone rcat`) without touching disk.

Because the runner never saves the weights locally, you aren't limited by GitHub's ~14 GB runner disk. A 6-hour cron loop picks up where the previous run left off, skips anything already uploaded with a matching byte size, and automatically disables the workflow once every file in your list is verified.

## how it works

1. `sync.py` decodes a gzipped + base64 manifest stored in a GitHub secret (`MANIFEST_GZ_B64`) so your model list and folder paths stay private even in a public repo.
2. Five matrix shards run in parallel, streaming files straight into `rclone rcat` using your `RCLONE_CONF` secret.
3. When all five shards finish, a verification job compares your Hugging Face file trees against your cloud remote. If zero files are missing, it turns off the 6-hour schedule on its own.

## setup

Fork this repo (keep it public if you want unlimited free Actions minutes—none of your paths, tokens, or model names are printed in the logs), then add these repository secrets under **Settings -> Secrets and variables -> Actions**:

- `RCLONE_CONF` — the contents of your local `rclone.conf` (e.g. a configured Dropbox, Google Drive, or S3 remote).
- `MANIFEST_GZ_B64` — your `models.json`, gzipped and base64-encoded (see below).
- `HF_TOKEN` *(optional)* — a read-only Hugging Face token if any of your models are gated.

### writing `models.json`

```json
{
  "dropbox_base_path": "dropbox:Open AI Models",
  "models": [
    {
      "batch": "runnable-first",
      "repo_id": "bartowski/Llama-3.1-8B-Instruct-GGUF",
      "dest_subpath": "Llama-3.1-8B",
      "include_patterns": "*Q4_K_M.gguf,README.md",
      "exclude_patterns": "",
      "enabled": true
    }
  ]
}
```

- `batch` controls priority order: `runnable-first`, then `mid-tier`, then `heavy`.
- `include_patterns` lets you grab just one quant (like `*Q4_K_M.gguf`) instead of mirroring a 1 TB multi-quant repo. Leave it empty to pull everything.

Encode it to a single string and save it as `MANIFEST_GZ_B64`:

```bash
python3 -c "import base64, gzip; print(base64.b64encode(gzip.compress(open('models.json','rb').read(), 9)).decode())"
```

### running it

Kick off the first run manually from the **Actions** tab (choose `all-ordered`, or test with `dry_run: true` first). After that, the workflow loops every 6 hours until everything lands, then shuts itself off.

## notes

- Public logs only print shard/item indices and transfer progress—no repo IDs or remote paths.
- Keep `HF_TOKEN` strictly read-only.
