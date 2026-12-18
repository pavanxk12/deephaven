"""Read an archive made by kafka_eod_archive.sh back into rows.

    python kafka_archive_read.py fo_20261218.kcat.zst                     -> fo_20261218.parquet (every field, every message)
    python kafka_archive_read.py fo_20261218.kcat.zst --tokens 58872 26000 -> only those instrument tokens

In code:  for ts_ms, token, rec in records("fo_20261218.kcat.zst"): ...
Needs: zstandard, fastavro (and pandas + pyarrow to write parquet). The schemas come from the .schemas.json saved next to it.
"""
import io, json, struct, sys

import zstandard
from fastavro import parse_schema, schemaless_reader


def _schemas(path):
    with open(path.replace(".kcat.zst", ".schemas.json")) as f:
        return {s["id"]: parse_schema(json.loads(s["schema"])) for s in json.load(f)}


def _field(r):
    """A text field up to its tab."""
    out = b""
    while (c := r.read(1)) not in (b"\t", b""):
        out += c
    return out


def records(path, tokens=None):
    """Yield (kafka timestamp ms, token, decoded record) for each message, in the order Kafka gave them."""
    schemas = _schemas(path)
    want = set(tokens) if tokens else None
    with open(path, "rb") as fh:
        r = io.BufferedReader(zstandard.ZstdDecompressor(max_window_size=1 << 31).stream_reader(fh), 1 << 20)
        while True:
            ts = _field(r)
            if not ts:
                return
            klen = int(_field(r))
            key = r.read(klen) if klen > 0 else b""
            vlen = struct.unpack(">i", r.read(4))[0]
            val = r.read(vlen) if vlen > 0 else b""
            token = struct.unpack(">i", key)[0] if len(key) == 4 else None
            if want is not None and token not in want:
                continue
            if len(val) < 5 or val[0] != 0:                     # not Confluent-framed Avro
                continue
            rec = schemaless_reader(io.BytesIO(val[5:]), schemas[struct.unpack(">I", val[1:5])[0]], None)
            yield int(ts), token, rec


if __name__ == "__main__":
    import pandas as pd
    src = sys.argv[1]
    toks = [int(t) for t in sys.argv[sys.argv.index("--tokens") + 1:]] if "--tokens" in sys.argv else None
    rows = [dict(rec, kts=ts, token=tok) for ts, tok, rec in records(src, toks)]
    out = src.replace(".kcat.zst", ".parquet")
    pd.DataFrame(rows).to_parquet(out, index=False, compression="zstd")
    print(f"{len(rows):,} rows -> {out}")
