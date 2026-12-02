"""Stream the complete CFPB historical ZIP to a date-partitioned raw folder."""
import argparse
import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

URL = "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
CHUNK_SIZE = 1024 * 1024
# Stop after this many consecutive attempts that add no bytes. Attempts that make progress
# (for example after a dropped connection on a slow network) do not count towards it.
MAX_ATTEMPTS = 3
# Absolute bound on attempts, so a download never retries forever.
MAX_TOTAL_ATTEMPTS = 50
CONNECT_TIMEOUT = 15
READ_TIMEOUT = 120
RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}


def _read_json(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _hash_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest


def _resume_state(part_path, state_path):
    """Return (offset, validator) for a partial download that can be resumed safely.

    A partial file is only resumed when its state file records the server's ETag or
    Last-Modified value; the server then sends the rest only if the archive has not changed
    (If-Range). Anything else is discarded and the download starts again.
    """
    state = _read_json(state_path) if state_path.exists() else None
    if part_path.exists() and state and state.get("url") == URL and state.get("validator"):
        return part_path.stat().st_size, state["validator"]
    part_path.unlink(missing_ok=True)
    state_path.unlink(missing_ok=True)
    return 0, None


def download(output_dir: Path, force: bool = False, session=requests) -> dict:
    """Download atomically and resume after dropped connections; existing complete archives
    are preserved by default."""
    output_dir.mkdir(parents=True, exist_ok=True)
    final_path = output_dir / "complaints.csv.zip"
    metadata_path = output_dir / "download_metadata.json"
    part_path = output_dir / "complaints.csv.zip.part"
    state_path = output_dir / "complaints.csv.zip.part.json"
    if final_path.exists() and not force:
        raise FileExistsError(f"Archive already exists; use --force to replace it: {final_path}")

    last_error = None
    attempt = 0
    stalled = 0
    resumed_count = 0
    while attempt < MAX_TOTAL_ATTEMPTS:
        attempt += 1
        offset, validator = _resume_state(part_path, state_path)
        headers = {}
        if offset and validator:
            headers = {"Range": f"bytes={offset}-", "If-Range": validator}
        status = None
        added = 0
        keep_partial = False
        try:
            with session.get(URL, stream=True, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
                             headers=headers) as response:
                status = response.status_code
                response_headers = getattr(response, "headers", None) or {}
                if status == 416:
                    # The range is not valid for the current archive; start again.
                    raise requests.RequestException("Server rejected the resume range")
                response.raise_for_status()
                content_range = response_headers.get("Content-Range", "")
                resuming = status == 206 and content_range.startswith(f"bytes {offset}-")
                if status == 206 and not resuming:
                    raise requests.RequestException(f"Unexpected Content-Range: {content_range!r}")
                if resuming:
                    sha256 = _hash_file(part_path)
                    mode = "ab"
                    resumed_count += 1
                else:
                    # Full response (first attempt, no range support or the archive changed).
                    sha256 = hashlib.sha256()
                    mode = "wb"
                    offset = 0
                    new_validator = response_headers.get("ETag") or response_headers.get("Last-Modified")
                    state_path.unlink(missing_ok=True)
                    if new_validator:
                        state_path.write_text(json.dumps({"url": URL, "validator": new_validator}),
                                              encoding="utf-8")
                keep_partial = True
                with part_path.open(mode) as stream:
                    for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                        if chunk:
                            stream.write(chunk)
                            sha256.update(chunk)
                            added += len(chunk)
                    stream.flush()
                    os.fsync(stream.fileno())
            size = offset + added
            if size == 0:
                raise requests.RequestException("The server returned an empty archive")
            expected = response_headers.get("Content-Length")
            if expected is not None and added != int(expected):
                raise requests.RequestException(
                    f"Transfer ended early: received {added} of {expected} bytes")
            downloaded_at = datetime.now(timezone.utc).isoformat()
            metadata = {
                "source_url": URL,
                "http_status": status,
                "attempt_count": attempt,
                "retry_count": attempt - 1,
                "resumed_count": resumed_count,
                "downloaded_at_utc": downloaded_at,
                "size_bytes": size,
                "sha256": sha256.hexdigest(),
            }
            # Keep the previous final archive intact until the new transfer is complete.
            os.replace(part_path, final_path)
            state_path.unlink(missing_ok=True)
            temp_metadata = metadata_path.with_suffix(".json.part")
            temp_metadata.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
            os.replace(temp_metadata, metadata_path)
            return metadata
        except requests.HTTPError as exc:
            last_error = exc
            response_status = getattr(exc.response, "status_code", status)
            if response_status not in RETRYABLE_STATUS:
                break
        except (requests.Timeout, requests.ConnectionError, requests.RequestException, OSError) as exc:
            last_error = exc
        finally:
            if not keep_partial or not state_path.exists():
                # Without a validator the partial file cannot be resumed safely.
                part_path.unlink(missing_ok=True)
        stalled = 0 if added else stalled + 1
        if stalled >= MAX_ATTEMPTS:
            break
        received = part_path.stat().st_size if part_path.exists() else 0
        print(f"Attempt {attempt} interrupted after {received} bytes: {last_error}; retrying", flush=True)
        delay = min(2 ** (stalled or 1), 8) + random.uniform(0, 0.25)
        time.sleep(delay)
    part_path.unlink(missing_ok=True)
    state_path.unlink(missing_ok=True)
    raise RuntimeError(f"Download failed after {attempt} attempt(s): {last_error}") from last_error


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ingest-date", help="Partition date YYYY-MM-DD (default: today UTC)")
    parser.add_argument("--force", action="store_true", help="Replace an existing archive after a successful download")
    args = parser.parse_args(argv)
    ingest_date = args.ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    output_dir = Path("data/raw/cfpb/full_load") / f"ingest_date={ingest_date}"
    if (output_dir / "complaints.csv.zip").exists() and not args.force:
        print(f"Archive already exists; preserving it: {output_dir / 'complaints.csv.zip'}")
        print("Use --force to download a replacement.")
        return
    info = download(output_dir, force=args.force)
    print(f"Saved to: {output_dir / 'complaints.csv.zip'}")
    print(f"HTTP status: {info['http_status']}; retries: {info['retry_count']}")
    print(f"Size: {info['size_bytes']} bytes; SHA-256: {info['sha256']}")


if __name__ == "__main__":
    main()
