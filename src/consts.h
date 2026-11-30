/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#ifndef CONSTS_H
#define CONSTS_H

#include "RedisModulesSDK/redismodule.h"

#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <ctype.h>
#include <assert.h>

#if defined(__GNUC__)
#define likely(x) __builtin_expect((x), 1)
#define unlikely(x) __builtin_expect((x), 0)
#elif _MSC_VER
#define likely(x) (x)
#define unlikely(x) (x)
#endif

#ifndef really_inline
#define really_inline __attribute__((always_inline)) inline
#endif // really_inline

#ifndef __unused
#define __unused __attribute__((unused))
#endif

#define SAMPLE_SIZE sizeof(Sample)

#define timestamp_t uint64_t
#define api_timestamp_t uint64_t
#define TSDB_ERR_TIMESTAMP_TOO_OLD -1
#define TSDB_OK 0
#define TSDB_ERROR -1
#define TSDB_NOTEXISTS 2
#define TSDB_ERR_TIMESTAMP_OCCUPIED -2

/* TS.CREATE Defaults */
#define RETENTION_TIME_DEFAULT 0LL
#define Chunk_SIZE_BYTES_SECS 4096LL // fills one page 4096
#define SPLIT_FACTOR 1.2
#define DEFAULT_DUPLICATE_POLICY DP_BLOCK

/* TS.Range Aggregation types */
typedef enum
{
    TS_AGG_INVALID = -1,
    TS_AGG_NONE = 0,
    TS_AGG_MIN,
    TS_AGG_MAX,
    TS_AGG_SUM,
    TS_AGG_AVG,
    TS_AGG_COUNT,
    TS_AGG_FIRST,
    TS_AGG_LAST,
    TS_AGG_RANGE,
    TS_AGG_STD_P,
    TS_AGG_STD_S,
    TS_AGG_VAR_P,
    TS_AGG_VAR_S,
    TS_AGG_TWA,
    TS_AGG_COUNT_NAN,
    TS_AGG_COUNT_ALL,
    TS_AGG_TYPES_MAX
} TS_AGG_TYPES_T;

typedef enum DuplicatePolicy
{
    DP_INVALID = -1,
    DP_NONE = 0,
    DP_BLOCK = 1,
    DP_LAST = 2,
    DP_FIRST = 3,
    DP_MIN = 4,
    DP_MAX = 5,
    DP_SUM = 6,
} DuplicatePolicy;

static inline __attribute__((always_inline)) const char *DuplicatePolicyToString(
    const DuplicatePolicy policy) {
    switch (policy) {
        case DP_NONE:
            return "none";
        case DP_BLOCK:
            return "block";
        case DP_LAST:
            return "last";
        case DP_FIRST:
            return "first";
        case DP_MIN:
            return "min";
        case DP_MAX:
            return "max";
        case DP_SUM:
            return "sum";
        case DP_INVALID:
            return "invalid";
        default:
            return "unknown";
    }
}

/* Series struct options */
#define SERIES_OPT_UNCOMPRESSED 0x1

#define SERIES_OPT_COMPRESSED_GORILLA 0x2

#define SERIES_OPT_DEFAULT_COMPRESSION SERIES_OPT_COMPRESSED_GORILLA

/* LibMR Protocol */
typedef enum LibmrProtocol
{
    LIBMR_PROTOCOL_UNKNOWN = 0,
    LIBMR_PROTOCOL_GEARS = 1,
    LIBMR_PROTOCOL_INTERNAL = 2,
} LibmrProtocol;

#define LIBMR_PROTOCOL_DEFAULT LIBMR_PROTOCOL_INTERNAL

#define LIBMR_PROTOCOL_UNKNOWN_STR "UNKNOWN"
#define LIBMR_PROTOCOL_GEARS_STR "GEARS"
#define LIBMR_PROTOCOL_INTERNAL_STR "INTERNAL"

static inline __attribute__((always_inline))
const char *LibmrProtocolToString(const LibmrProtocol protocol) {
    switch (protocol) {
        case LIBMR_PROTOCOL_UNKNOWN:
            return LIBMR_PROTOCOL_UNKNOWN_STR;
        case LIBMR_PROTOCOL_GEARS:
            return LIBMR_PROTOCOL_GEARS_STR;
        case LIBMR_PROTOCOL_INTERNAL:
            return LIBMR_PROTOCOL_INTERNAL_STR;
        default:
            return "invalid";
    }
}

/* Chunk enum */
typedef enum
{
    CR_OK = 0,  // RM_OK
    CR_ERR = 1, // RM_ERR
    CR_END = 2, // END_OF_CHUNK
} ChunkResult;

/* parsing */

#define DUPLICATE_POLICY_ARG "DUPLICATE_POLICY"
#define TS_ADD_DUPLICATE_POLICY_ARG "ON_DUPLICATE"
#define UNCOMPRESSED_ARG_STR "uncompressed"
#define COMPRESSED_GORILLA_ARG_STR "compressed"

// Max number of label key/value pairs allowed on a series.
// This is enforced on command parsing and during RDB load.
#define TS_MAX_LABELS_COUNT 1024

// DC - Don't Care (Arbitrary value)
#define DC 0

#define SAMPLES_TO_BYTES(size) (size * sizeof(Sample))

#define min(a, b) (((a) < (b)) ? (a) : (b))

#define max(a, b) (((a) > (b)) ? (a) : (b))

#define __SWAP(x, y)                                                                               \
    do {                                                                                           \
        typeof(x) _x = x;                                                                          \
        typeof(y) _y = y;                                                                          \
        x = _y;                                                                                    \
        y = _x;                                                                                    \
    } while (0)

static inline int RMStringStrCmpUpper(RedisModuleString *rm_str, const char *str) {
    size_t str_len;
    const char *rm_str_cstr = RedisModule_StringPtrLen(rm_str, &str_len);
    char input_upper[str_len + 1];
    for (int i = 0; i < str_len; i++) {
        input_upper[i] = toupper(rm_str_cstr[i]);
    }
    input_upper[str_len] = '\0';
    return strcmp(input_upper, str);
}

extern bool _dontAssertOnFailiure;

// Assert in debug builds; warn in release builds (or when tests suppress assertions).
// Evaluate condition once and keep control flow at the call site.
#if defined(DEBUG) || defined(DEBUG_ASSERTIONS)
#define DEBUG_ASSERT_OR_WARN(condition, message)                                                   \
    do {                                                                                           \
        if (unlikely(!(condition))) {                                                              \
            RedisModule_Assert(_dontAssertOnFailiure);                                             \
            extern RedisModuleCtx *mr_staticCtx;                                                   \
            RedisModule_Log(mr_staticCtx, REDISMODULE_LOGLEVEL_WARNING, "%s", (message));          \
        }                                                                                          \
    } while (0)
#else
#define DEBUG_ASSERT_OR_WARN(condition, message)                                                   \
    do {                                                                                           \
        if (unlikely(!(condition))) {                                                              \
            extern RedisModuleCtx *mr_staticCtx;                                                   \
            RedisModule_Log(mr_staticCtx, REDISMODULE_LOGLEVEL_WARNING, "%s", (message));          \
        }                                                                                          \
    } while (0)
#endif

#ifdef DEBUG
#define _log_if(cond, ...)                                                                         \
    do {                                                                                           \
        if (!_dontAssertOnFailiure) {                                                              \
            assert(!(cond));                                                                       \
        } else {                                                                                   \
            extern RedisModuleCtx *rts_staticCtx;                                                  \
            if (unlikely(cond)) {                                                                  \
                RedisModule_Log(rts_staticCtx, REDISMODULE_LOGLEVEL_WARNING, ##__VA_ARGS__);       \
            }                                                                                      \
        }                                                                                          \
    } while (0)
#else
#define _log_if(cond, ...)                                                                         \
    do {                                                                                           \
        extern RedisModuleCtx *rts_staticCtx;                                                      \
        if (unlikely(cond)) {                                                                      \
            RedisModule_Log(rts_staticCtx, REDISMODULE_LOGLEVEL_WARNING, ##__VA_ARGS__);           \
        }                                                                                          \
    } while (0)
#endif

#endif
