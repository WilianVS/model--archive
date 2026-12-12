# model--archive

Stream open-weight models straight from Hugging Face into cloud storage without downloading them to your own machine first.

Instead of pulling weights to local disk and re-uploading on a home connection, the workflow pipes files directly into `rclone rcat` inside GitHub Actions. Already-uploaded files are skipped by size, and the schedule turns itself off automatically once every file in your manifest is verified.

## setup

Fork the repo, then add these repository secrets under **Settings -> Secrets and variables -> Actions**:

- `RCLONE_CONF` — your `rclone.conf` pointing to whatever cloud remote you use.
- `MANIFEST_GZ_B64` — your `models.json`, gzipped and base64-encoded.
- `HF_TOKEN` *(optional)* — a read-only Hugging Face token if you need access to gated repos.

### manifest format

```json
{
  "dropbox_base_path": "remote:models",
  "models": [
    {
      "batch": "runnable-first",
      "repo_id": "owner/model-repo",
      "dest_subpath": "model-folder",
      "include_patterns": "*.gguf,README.md",
      "exclude_patterns": "",
      "enabled": true
    }
  ]
}
```

Use `include_patterns` to grab specific files or leave it empty to mirror the whole repo, then encode it for `MANIFEST_GZ_B64`:

```bash
python3 -c "import base64, gzip; print(base64.b64encode(gzip.compress(open('models.json','rb').read(), 9)).decode())"
```

### running

Trigger the first run from the **Actions** tab (use `dry_run: true` to test). After that it runs on schedule until everything is synced, then disables itself.
