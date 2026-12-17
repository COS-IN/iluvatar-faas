import gzip
import hashlib
import os
import time
import traceback

cold = True


def _md5_file(path, chunk_size=65536):
    h = hashlib.md5()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def main(args):
    global cold
    was_cold = cold
    cold = False
    glob_start = time.time()
    try:
        args = args or {}
        if "file_size_kb" in args:
            payload_bytes = int(float(args["file_size_kb"]) * 1024)
        elif "file_size" in args:
            payload_bytes = int(float(args["file_size"]) * 1024 * 1024)
        else:
            # Default: 512 KB (10x smaller than gzip_compression's 5 MB)
            payload_bytes = 512 * 1024

        sleep_ms = float(args.get("sleep_ms", 50.0))
        md5_iters = max(1, int(args.get("md5_iters", 1)))

        file_write_path = "/tmp/file"
        gz_path = "/tmp/result.gz"

        # 1. Generate payload & write to /tmp
        t0 = time.time()
        with open(file_write_path, "wb") as f:
            f.write(os.urandom(payload_bytes))
        disk_latency = time.time() - t0

        # 2. Gzip compress
        t1 = time.time()
        with open(file_write_path, "rb") as f:
            with gzip.open(gz_path, "wb") as gz:
                gz.writelines(f)
        compress_latency = time.time() - t1

        # 3. Sleep to mimic IO wait
        t2 = time.time()
        if sleep_ms > 0:
            time.sleep(sleep_ms / 1000.0)
        sleep_latency = time.time() - t2

        # 4. Run md5sum on compressed output
        t3 = time.time()
        digest = ""
        for _ in range(md5_iters):
            digest = _md5_file(gz_path)
        md5_latency = time.time() - t3

        glob_end = time.time()
        return {
            "body": {
                "cold": was_cold,
                "start": glob_start,
                "end": glob_end,
                "latency": glob_end - glob_start,
                "disk_write": disk_latency,
                "compress": compress_latency,
                "sleep": sleep_latency,
                "md5": md5_latency,
                "md5_digest": digest,
                "file_size_kb": payload_bytes / 1024.0,
                "sleep_ms": sleep_ms,
            }
        }
    except Exception:
        glob_end = time.time()
        return {
            "body": {
                "cust_error": traceback.format_exc(),
                "cold": was_cold,
                "start": glob_start,
                "end": glob_end,
                "latency": glob_end - glob_start,
            }
        }
