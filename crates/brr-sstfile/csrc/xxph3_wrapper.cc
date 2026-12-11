// Thin wrapper around RocksDB's preview XXH3 (XXPH3) hash function.
//
// RocksDB uses a forked preview version of XXH3 that produces different
// outputs than the final/stable XXH3 (xxHash >= 0.8.0). The bloom filter
// is built using this preview hash, so we must match it exactly.

#include <cstddef>
#include <cstdint>

#include "xxph3.h"

// The vendored RocksDB header defines its own ROCKSDB_ namespace. Keeping that
// header byte-for-byte upstream makes future compatibility checks mechanical.
extern "C" uint64_t brr_xxph3_64(const void* data, size_t len) {
    return ROCKSDB_XXPH3_64bits(data, len);
}
