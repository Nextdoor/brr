# Vendored RocksDB XXPH3

`xxph3.h` is copied from upstream RocksDB so `brr-sstfile` can match
RocksDB's SST bloom-filter hash exactly. Modern RocksDB bloom filters use
`Hash64` / `GetSliceHash64`, which still routes through RocksDB's preview
XXH3 implementation (`XXPH3`) rather than stable `XXH3`.

Source:

- Repository: <https://github.com/facebook/rocksdb>
- Commit: `768de6e50db510f8c8f1cfa1331a7544c7abbe83`
- Path: `util/xxph3.h`
- Raw URL: <https://raw.githubusercontent.com/facebook/rocksdb/768de6e50db510f8c8f1cfa1331a7544c7abbe83/util/xxph3.h>
- Local SHA-256: `3b43bdb4faa245bfe1179c5ea4c3b2927728ec99e45680180ec23667aabcd6a9`

Keep `xxph3.h` byte-for-byte identical to the upstream file. The local wrapper
is `xxph3_wrapper.cc`; it exposes only `brr_xxph3_64` to Rust and calls the
upstream namespaced `ROCKSDB_XXPH3_64bits` function.

To verify or refresh the vendored header:

```sh
commit=768de6e50db510f8c8f1cfa1331a7544c7abbe83
curl -fsSL "https://raw.githubusercontent.com/facebook/rocksdb/${commit}/util/xxph3.h" \
  -o /tmp/rocksdb-xxph3.h
cmp crates/brr-sstfile/csrc/xxph3.h /tmp/rocksdb-xxph3.h
sha256sum crates/brr-sstfile/csrc/xxph3.h
```
