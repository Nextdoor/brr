//  Copyright (c) Facebook, Inc. and its affiliates. All Rights Reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
//  xxHash - Extremely Fast Hash algorithm
//  Header File
//  Copyright (C) 2012-2016, Yann Collet.
//
//  BSD 2-Clause License (http://www.opensource.org/licenses/bsd-license.php)
//
//  Redistribution and use in source and binary forms, with or without
//  modification, are permitted provided that the following conditions are
//  met:
//
//      * Redistributions of source code must retain the above copyright
//  notice, this list of conditions and the following disclaimer.
//      * Redistributions in binary form must reproduce the above
//  copyright notice, this list of conditions and the following disclaimer
//  in the documentation and/or other materials provided with the
//  distribution.
//
//  THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
//  "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
//  LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
//  A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
//  OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
//  SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
//  LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
//  DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
//  THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
//  (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
//  OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
//
//  You can contact the author at :
//  - xxHash source repository : https://github.com/Cyan4973/xxHash
//
//  Ported to Rust from the scalar path of the vendored csrc/xxph3.h, which
//  RocksDB forked from a preview version of xxHash (see that file).

//! Pure-Rust port of RocksDB's preview XXH3 (`XXPH3_64bits`, seed 0).
//!
//! Production hashes bloom keys through the vendored C implementation
//! (`csrc/xxph3.h` via `brr_xxph3_64`). Miri cannot call foreign functions, so
//! under Miri [`super::bloom_hash`] uses this port instead, which lets the
//! new-format bloom probe and every lookup path that consults a filter run
//! under the interpreter. Native tests check it against the C shim
//! byte-for-byte across every length class.
//!
//! This is the scalar code path of `csrc/xxph3.h` (64-bit accumulators,
//! default secret, seed 0), including RocksDB's empty-input modification.

const PRIME32_1: u64 = 0x9E37_79B1;
const PRIME32_2: u64 = 0x85EB_CA77;
const PRIME32_3: u64 = 0xC2B2_AE3D;
const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;

const STRIPE_LEN: usize = 64;
const SECRET_CONSUME_RATE: usize = 8;
const ACC_NB: usize = STRIPE_LEN / 8;
const SECRET_SIZE_MIN: usize = 136;
const MIDSIZE_MAX: usize = 240;
const MIDSIZE_STARTOFFSET: usize = 3;
const MIDSIZE_LASTOFFSET: usize = 17;
const SECRET_LASTACC_START: usize = 7;
const SECRET_MERGEACCS_START: usize = 11;

#[rustfmt::skip]
const SECRET: [u8; 192] = [
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
];

fn read32(b: &[u8], at: usize) -> u64 {
    u64::from(u32::from_le_bytes(
        b[at..at + 4].try_into().expect("4 bytes"),
    ))
}

fn read64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().expect("8 bytes"))
}

fn mul128_fold64(lhs: u64, rhs: u64) -> u64 {
    let product = u128::from(lhs) * u128::from(rhs);
    (product as u64) ^ ((product >> 64) as u64)
}

fn avalanche(mut h: u64) -> u64 {
    h ^= h >> 37;
    h = h.wrapping_mul(PRIME64_3);
    h ^ (h >> 32)
}

fn len_1to3(input: &[u8]) -> u64 {
    let len = input.len();
    let c1 = u32::from(input[0]);
    let c2 = u32::from(input[len >> 1]);
    let c3 = u32::from(input[len - 1]);
    let combined = c1 | (c2 << 8) | (c3 << 16) | ((len as u32) << 24);
    let keyed = u64::from(combined) ^ read32(&SECRET, 0);
    avalanche(keyed.wrapping_mul(PRIME64_1))
}

fn len_4to8(input: &[u8]) -> u64 {
    let len = input.len();
    let lo = read32(input, 0);
    let hi = read32(input, len - 4);
    let keyed = (lo | (hi << 32)) ^ read64(&SECRET, 0);
    let mix = (len as u64).wrapping_add((keyed ^ (keyed >> 51)).wrapping_mul(PRIME32_1));
    avalanche((mix ^ (mix >> 47)).wrapping_mul(PRIME64_2))
}

fn len_9to16(input: &[u8]) -> u64 {
    let len = input.len();
    let lo = read64(input, 0) ^ read64(&SECRET, 0);
    let hi = read64(input, len - 8) ^ read64(&SECRET, 8);
    let acc = (len as u64)
        .wrapping_add(lo.wrapping_add(hi))
        .wrapping_add(mul128_fold64(lo, hi));
    avalanche(acc)
}

fn mix16(input: &[u8], at: usize, secret_at: usize) -> u64 {
    mul128_fold64(
        read64(input, at) ^ read64(&SECRET, secret_at),
        read64(input, at + 8) ^ read64(&SECRET, secret_at + 8),
    )
}

fn len_17to128(input: &[u8]) -> u64 {
    let len = input.len();
    let mut acc = (len as u64).wrapping_mul(PRIME64_1);
    if len > 32 {
        if len > 64 {
            if len > 96 {
                acc = acc.wrapping_add(mix16(input, 48, 96));
                acc = acc.wrapping_add(mix16(input, len - 64, 112));
            }
            acc = acc.wrapping_add(mix16(input, 32, 64));
            acc = acc.wrapping_add(mix16(input, len - 48, 80));
        }
        acc = acc.wrapping_add(mix16(input, 16, 32));
        acc = acc.wrapping_add(mix16(input, len - 32, 48));
    }
    acc = acc.wrapping_add(mix16(input, 0, 0));
    acc = acc.wrapping_add(mix16(input, len - 16, 16));
    avalanche(acc)
}

fn len_129to240(input: &[u8]) -> u64 {
    let len = input.len();
    let mut acc = (len as u64).wrapping_mul(PRIME64_1);
    for i in 0..8 {
        acc = acc.wrapping_add(mix16(input, 16 * i, 16 * i));
    }
    acc = avalanche(acc);
    for i in 8..len / 16 {
        acc = acc.wrapping_add(mix16(input, 16 * i, 16 * (i - 8) + MIDSIZE_STARTOFFSET));
    }
    acc = acc.wrapping_add(mix16(input, len - 16, SECRET_SIZE_MIN - MIDSIZE_LASTOFFSET));
    avalanche(acc)
}

fn accumulate_512(acc: &mut [u64; ACC_NB], input: &[u8], at: usize, secret_at: usize) {
    for (i, lane) in acc.iter_mut().enumerate() {
        let data = read64(input, at + 8 * i);
        let key = data ^ read64(&SECRET, secret_at + 8 * i);
        *lane = lane
            .wrapping_add(data)
            .wrapping_add((key & 0xFFFF_FFFF).wrapping_mul(key >> 32));
    }
}

fn scramble(acc: &mut [u64; ACC_NB], secret_at: usize) {
    for (i, lane) in acc.iter_mut().enumerate() {
        let mut a = *lane;
        a ^= a >> 47;
        a ^= read64(&SECRET, secret_at + 8 * i);
        *lane = a.wrapping_mul(PRIME32_1);
    }
}

fn hash_long(input: &[u8]) -> u64 {
    let len = input.len();
    let mut acc = [
        PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
    ];
    let nb_rounds = (SECRET.len() - STRIPE_LEN) / SECRET_CONSUME_RATE;
    let block_len = STRIPE_LEN * nb_rounds;
    let nb_blocks = len / block_len;
    for n in 0..nb_blocks {
        for s in 0..nb_rounds {
            accumulate_512(
                &mut acc,
                input,
                n * block_len + s * STRIPE_LEN,
                s * SECRET_CONSUME_RATE,
            );
        }
        scramble(&mut acc, SECRET.len() - STRIPE_LEN);
    }
    let nb_stripes = (len - block_len * nb_blocks) / STRIPE_LEN;
    for s in 0..nb_stripes {
        accumulate_512(
            &mut acc,
            input,
            nb_blocks * block_len + s * STRIPE_LEN,
            s * SECRET_CONSUME_RATE,
        );
    }
    if len & (STRIPE_LEN - 1) != 0 {
        accumulate_512(
            &mut acc,
            input,
            len - STRIPE_LEN,
            SECRET.len() - STRIPE_LEN - SECRET_LASTACC_START,
        );
    }
    let mut result = (len as u64).wrapping_mul(PRIME64_1);
    for pair in 0..4 {
        let s = SECRET_MERGEACCS_START + 16 * pair;
        result = result.wrapping_add(mul128_fold64(
            acc[2 * pair] ^ read64(&SECRET, s),
            acc[2 * pair + 1] ^ read64(&SECRET, s + 8),
        ));
    }
    avalanche(result)
}

/// `XXPH3_64bits(input, len)`: RocksDB's bloom-filter key hash.
pub(crate) fn xxph3_64(input: &[u8]) -> u64 {
    match input.len() {
        // RocksDB modification: hash the seed instead of returning zero.
        0 => mul128_fold64(read64(&SECRET, 0), PRIME64_2),
        1..=3 => len_1to3(input),
        4..=8 => len_4to8(input),
        9..=16 => len_9to16(input),
        17..=128 => len_17to128(input),
        129..=MIDSIZE_MAX => len_129to240(input),
        _ => hash_long(input),
    }
}

#[cfg(test)]
mod tests;
