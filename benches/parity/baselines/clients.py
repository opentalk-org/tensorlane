"""The Python baseline tournament: four S3 clients behind one small interface.

Each variant is tuned on its own (concurrency, part size); the harness picks the fastest per
point before timing and freezes it. Settings that would make the script do more work than `tl`
are off: no `Expect: 100-continue` (an extra wait per PUT; `tl` never sends it) and checksums only
when required (`tl` signs a SHA-256 payload hash, which botocore also does over plain HTTP)."""

import asyncio
import io
from concurrent.futures import ThreadPoolExecutor

ACCESS, SECRET, REGION = "parity-access", "parity-secret", "auto"
MIB = 1 << 20


class Client:
    def __init__(self, endpoint: str, bucket: str, concurrency: int, part: int):
        self.endpoint, self.bucket, self.concurrency, self.part = endpoint, bucket, concurrency, part
        self.pool = ThreadPoolExecutor(concurrency)

    def get_many(self, keys: list[str]) -> list[bytes]:
        return list(self.pool.map(self.get, keys))

    def put_many(self, items: list[tuple[str, bytes]]) -> None:
        list(self.pool.map(lambda kv: self.put(*kv), items))

    def get_large(self, key: str, size: int) -> bytes:
        """Concurrent ranged GETs of `part` bytes (one GET at or below `part`)."""
        if size <= self.part:
            return self.get(key)
        spans = [(a, min(a + self.part, size)) for a in range(0, size, self.part)]
        out = bytearray(size)
        def fetch(span):
            out[span[0]:span[1]] = self.get_range(key, *span)
        list(self.pool.map(fetch, spans))
        return bytes(out)


class Boto3(Client):
    name = "boto3"

    def __init__(self, endpoint, bucket, concurrency, part, crt: bool = False):
        super().__init__(endpoint, bucket, concurrency, part)
        import boto3
        import botocore.handlers
        from boto3.s3.transfer import TransferConfig
        from botocore.config import Config

        self.s3 = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id=ACCESS, aws_secret_access_key=SECRET,
            region_name=REGION,
            config=Config(max_pool_connections=max(10, concurrency), retries={"mode": "standard", "max_attempts": 6},
                          request_checksum_calculation="when_required", response_checksum_validation="when_required",
                          s3={"addressing_style": "path"}))
        for op in ("PutObject", "UploadPart"):
            self.s3.meta.events.unregister(f"before-call.s3.{op}", botocore.handlers.add_expect_header)
        self.transfer = TransferConfig(
            multipart_threshold=part, multipart_chunksize=part, max_concurrency=concurrency,
            preferred_transfer_client="crt" if crt else "classic")
        if crt:
            self.name = "boto3-crt"

    def get(self, key):
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def get_range(self, key, start, end):
        return self.s3.get_object(Bucket=self.bucket, Key=key, Range=f"bytes={start}-{end - 1}")["Body"].read()

    def put(self, key, data):
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)

    def put_large(self, key, data):
        self.s3.upload_fileobj(io.BytesIO(data), self.bucket, key, Config=self.transfer)

    def get_large(self, key, size):
        if size <= self.part:
            return self.get(key)
        out = io.BytesIO()
        self.s3.download_fileobj(self.bucket, key, out, Config=self.transfer)
        return out.getvalue()

    def copy(self, source, dest):
        self.s3.copy_object(Bucket=self.bucket, Key=dest, CopySource={"Bucket": self.bucket, "Key": source})


class Obstore(Client):
    name = "obstore"

    def __init__(self, endpoint, bucket, concurrency, part):
        super().__init__(endpoint, bucket, concurrency, part)
        import obstore
        from obstore.store import S3Store

        self.ob = obstore
        self.store = S3Store(bucket, endpoint=endpoint, access_key_id=ACCESS, secret_access_key=SECRET,
                             region=REGION, virtual_hosted_style_request=False,
                             client_options={"allow_http": True, "pool_max_idle_per_host": str(concurrency)})
        self.loop = asyncio.new_event_loop()

    def get(self, key):
        return self.ob.get(self.store, key).bytes().to_bytes()

    def get_range(self, key, start, end):
        return self.ob.get_range(self.store, key, start=start, end=end).to_bytes()

    def put(self, key, data):
        self.ob.put(self.store, key, data, use_multipart=False)

    def put_large(self, key, data):
        self.ob.put(self.store, key, data, chunk_size=self.part, max_concurrency=self.concurrency,
                    use_multipart=len(data) > self.part)

    def _gather(self, coros):
        sem = asyncio.Semaphore(self.concurrency)
        async def bounded(c):
            async with sem:
                return await c
        async def all_of():
            return await asyncio.gather(*(bounded(c) for c in coros))
        return self.loop.run_until_complete(all_of())

    def get_many(self, keys):
        async def one(k):
            return (await (await self.ob.get_async(self.store, k)).bytes_async()).to_bytes()
        return self._gather([one(k) for k in keys])

    def put_many(self, items):
        self._gather([self.ob.put_async(self.store, k, d, use_multipart=False) for k, d in items])

    def get_large(self, key, size):
        if size <= self.part:
            return self.get(key)
        starts = list(range(0, size, self.part))
        ends = [min(s + self.part, size) for s in starts]
        return b"".join(b.to_bytes() for b in self.ob.get_ranges(self.store, key, starts=starts, ends=ends))

    def copy(self, source, dest):
        self.ob.copy(self.store, source, dest)


class PyArrowFs(Client):
    name = "pyarrow-fs"

    def __init__(self, endpoint, bucket, concurrency, part):
        super().__init__(endpoint, bucket, concurrency, part)
        import pyarrow
        import pyarrow.fs as fs

        pyarrow.set_io_thread_count(concurrency)
        self.fs = fs.S3FileSystem(endpoint_override=endpoint.removeprefix("http://"), scheme="http",
                                  access_key=ACCESS, secret_key=SECRET, region=REGION,
                                  check_directory_existence_before_creation=False)

    def path(self, key):
        return f"{self.bucket}/{key}"

    def get(self, key):
        with self.fs.open_input_stream(self.path(key)) as f:
            return f.read()

    def get_range(self, key, start, end):
        with self.fs.open_input_file(self.path(key)) as f:
            return f.read_at(end - start, start)

    def put(self, key, data):
        with self.fs.open_output_stream(self.path(key)) as f:
            f.write(data)

    put_large = put

    def copy(self, source, dest):
        self.fs.copy_file(self.path(source), self.path(dest))


VARIANTS = {
    "boto3": lambda e, b, c, p: Boto3(e, b, c, p),
    "boto3-crt": lambda e, b, c, p: Boto3(e, b, c, p, crt=True),
    "obstore": Obstore,
    "pyarrow-fs": PyArrowFs,
}


def make(variant: str, endpoint: str, bucket: str, concurrency: int = 32, part: int = 16 * MIB) -> Client:
    return VARIANTS[variant](endpoint, bucket, concurrency, part)
