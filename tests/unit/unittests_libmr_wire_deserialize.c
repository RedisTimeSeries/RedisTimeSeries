/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/*
 * These tests feed crafted LibMR wire buffers to the inter-shard deserializers, the way a
 * malformed record arriving on the LibMR bus would (MOD-17697).
 *
 * The deserializers, the LibMR buffer primitives used to build the input, and the RedisModule_*
 * function pointers they call are all exported by redistimeseries.so, which the unit-test binary
 * links against; the stubs installed below stand in for the module API that is otherwise unbound
 * in a unit build. As in unittests_rdb_load_oom.c this relies on the executable's copies of the
 * RedisModule_* symbols winning over the .so's.
 *
 * Malformed cases assert that decoding rejects the input without crashing. The well-formed cases
 * guard against rejecting valid wire data.
 */

#include "minunit.h"

#include "chunk.h"
#include "consts.h"
#include "generic_chunk.h"
#include "libmr_integration.h"

#include "LibMR/src/mr.h"
#include "LibMR/src/utils/buffer.h"

#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <dlfcn.h>

/* ---------------------------------------------------------------- module API stubs ----------- */

typedef struct WireFakeString
{
    size_t len;
    char *data;
} WireFakeString;

static size_t wire_live_strings = 0;

static RedisModuleString *wire_stub_CreateString(RedisModuleCtx *ctx, const char *ptr, size_t len) {
    (void)ctx;
    WireFakeString *s = malloc(sizeof(*s));
    s->len = len;
    s->data = malloc(len + 1);
    if (len > 0) {
        memcpy(s->data, ptr, len);
    }
    s->data[len] = '\0';
    wire_live_strings++;
    return (RedisModuleString *)s;
}

static void wire_stub_FreeString(RedisModuleCtx *ctx, RedisModuleString *str) {
    (void)ctx;
    WireFakeString *s = (WireFakeString *)str;
    free(s->data);
    free(s);
    wire_live_strings--;
}

static void wire_stub_Log(RedisModuleCtx *ctx,
                          const char *level,
                          const char *fmt,
                          ...) { // NOSONAR: matches RedisModule_Log's variadic API.
    (void)ctx;
    (void)level;
    (void)fmt; // no-op; the rejection path logs a warning
}

typedef struct WireModuleApi
{
    RedisModuleString *(**createString)(RedisModuleCtx *, const char *, size_t);
    void (**freeString)(RedisModuleCtx *, RedisModuleString *);
    void (**log)(RedisModuleCtx *, const char *, const char *, ...);
} WireModuleApi;

static WireModuleApi wire_module_api;

/* On ELF, executable symbols interpose the copies in the linked module. macOS uses two-level
 * symbol lookup, so the module's RedisModule_* pointers must be set directly for unit tests. */
static void wire_bind_module_api(void) {
    if (wire_module_api.createString) {
        return;
    }

    Dl_info module_info;
    if (!dladdr((void *)SeriesRecord_Deserialize, &module_info)) {
        abort();
    }
    void *module = dlopen(module_info.dli_fname, RTLD_NOW);
    if (!module) {
        abort();
    }

    wire_module_api.createString = dlsym(module, "RedisModule_CreateString");
    wire_module_api.freeString = dlsym(module, "RedisModule_FreeString");
    wire_module_api.log = dlsym(module, "RedisModule_Log");
    if (!wire_module_api.createString || !wire_module_api.freeString || !wire_module_api.log) {
        abort();
    }
}

typedef struct WireStubs
{
    RedisModuleString *(*createString)(RedisModuleCtx *, const char *, size_t);
    void (*freeString)(RedisModuleCtx *, RedisModuleString *);
    void (*log)(RedisModuleCtx *, const char *, const char *, ...);
    RedisModuleString *(*moduleCreateString)(RedisModuleCtx *, const char *, size_t);
    void (*moduleFreeString)(RedisModuleCtx *, RedisModuleString *);
    void (*moduleLog)(RedisModuleCtx *, const char *, const char *, ...);
} WireStubs;

static WireStubs wire_install_stubs(void) {
    wire_bind_module_api();
    WireStubs saved = {
        RedisModule_CreateString,      RedisModule_FreeString,      RedisModule_Log,
        *wire_module_api.createString, *wire_module_api.freeString, *wire_module_api.log
    };
    RedisModule_CreateString = wire_stub_CreateString;
    RedisModule_FreeString = wire_stub_FreeString;
    RedisModule_Log = wire_stub_Log;
    *wire_module_api.createString = wire_stub_CreateString;
    *wire_module_api.freeString = wire_stub_FreeString;
    *wire_module_api.log = wire_stub_Log;
    wire_live_strings = 0;
    return saved;
}

static void wire_restore_stubs(WireStubs saved) {
    RedisModule_CreateString = saved.createString;
    RedisModule_FreeString = saved.freeString;
    RedisModule_Log = saved.log;
    *wire_module_api.createString = saved.moduleCreateString;
    *wire_module_api.freeString = saved.moduleFreeString;
    *wire_module_api.log = saved.moduleLog;
}

/* ---------------------------------------------------------------- wire buffer helpers -------- */

typedef struct WireBuf
{
    mr_Buffer buff;
    mr_BufferWriter writer;
    mr_BufferReader reader;
} WireBuf;

static void wire_buf_init(WireBuf *w) {
    mr_BufferInit(&w->buff, 256);
    mr_BufferWriterInit(&w->writer, &w->buff);
}

static void wire_buf_seal(WireBuf *w) {
    mr_BufferReaderInit(&w->reader, &w->buff);
}

/* Not mr_BufferFree(): that frees the mr_Buffer itself, and this one lives on the stack. */
static void wire_buf_free(WireBuf *w) {
    free(w->buff.buff);
    w->buff.buff = NULL;
}

static void wire_put_ll(WireBuf *w, long long v) {
    MRError *err = NULL;
    MR_SerializationCtxWriteLongLong(&w->writer, v, &err);
}

/* Mirrors SerializationCtxWriteRedisString(): the value plus its terminating NUL. */
static void wire_put_str(WireBuf *w, const char *s) {
    MRError *err = NULL;
    MR_SerializationCtxWriteBuffer(&w->writer, s, strlen(s) + 1, &err);
}

static void wire_put_buf(WireBuf *w, const char *data, size_t len) {
    MRError *err = NULL;
    MR_SerializationCtxWriteBuffer(&w->writer, data, len, &err);
}

/* Fields after limitLabels in the old (no resp3) QueryPredicates wire format. */
static void wire_put_empty_query_tail(WireBuf *w) {
    wire_put_ll(w, 0); // numAggClasses
    wire_put_ll(w, 0); // aggTimeDelta
    wire_put_ll(w, 0); // aggBucketTS
    wire_put_ll(w, 0); // aggEmpty
    wire_put_ll(w, 0); // alignment
    wire_put_ll(w, 0); // timestampAlignment
    wire_put_ll(w, 0); // filterByValueArgs.hasValue
    wire_put_ll(w, 0); // filterByTSArgs.hasValue
    wire_put_ll(w, 0); // excludeEmpty
}

static void *wire_stub_object_deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    (void)sctx;
    (void)error;
    return NULL;
}

MU_TEST(test_recordTypeFromObjectType_rejects_non_records_and_null_decoders) {
    MRRecordType recordType = { .type = { .deserialize = wire_stub_object_deserialize } };
    MRRecordType recordTypeWithoutDecoder = { 0 };
    MRObjectType nonRecordType = { .deserialize = wire_stub_object_deserialize };
    MRRecordType *recordTypes[] = { &recordType, &recordTypeWithoutDecoder };

    mu_assert(MR_RecordTypeFromObjectType(&recordType.type, recordTypes, 2) == &recordType,
              "a registered record with a decoder must be accepted");
    mu_assert(MR_RecordTypeFromObjectType(&recordTypeWithoutDecoder.type, recordTypes, 2) == NULL,
              "a registered record without a decoder must be rejected");
    mu_assert(MR_RecordTypeFromObjectType(&nonRecordType, recordTypes, 2) == NULL,
              "a registered non-record object must be rejected");
}

/* ---------------------------------------------------------------- MR_ownedBufferFrom --------- */

MU_TEST(test_ownedBufferFrom_rejects_declared_length_past_buffer) {
    WireBuf w;
    wire_buf_init(&w);
    /* A length field with no payload behind it: the reader reports this declared length while
     * returning NULL, so the size must not be trusted. */
    wire_put_ll(&w, (long long)1 << 40);
    wire_buf_seal(&w);

    size_t len = (size_t)-1;
    char *buf = MR_ownedBufferFrom(&w.reader, &len);

    mu_assert(buf == NULL, "a length that overruns the buffer must yield NULL");
    mu_assert_int_eq(0, (int)len);

    wire_buf_free(&w);
}

MU_TEST(test_ownedBufferFrom_reads_a_well_formed_buffer) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_buf(&w, "abcd", 4);
    wire_buf_seal(&w);

    size_t len = 0;
    char *buf = MR_ownedBufferFrom(&w.reader, &len);

    mu_assert(buf != NULL, "a well-formed buffer must still be returned");
    mu_assert_int_eq(4, (int)len);
    mu_assert(memcmp(buf, "abcd", 4) == 0, "payload must round-trip");

    free(buf);
    wire_buf_free(&w);
}

/* ---------------------------------------------------------------- uncompressed chunk --------- */

static void wire_put_uncompressed_chunk(WireBuf *w,
                                        long long numSamples,
                                        long long declaredSize,
                                        size_t payloadLen) {
    wire_put_ll(w, 1000); // base_timestamp
    wire_put_ll(w, numSamples);
    wire_put_ll(w, declaredSize);
    char *payload = calloc(payloadLen > 0 ? payloadLen : 1, 1);
    wire_put_buf(w, payload, payloadLen);
    free(payload);
}

MU_TEST(test_uncompressed_MRDeserialize_rejects_num_samples_past_buffer) {
    WireBuf w;
    wire_buf_init(&w);
    /* size matches the payload, but num_samples claims far more samples than fit: every later
     * chunk iteration would read past the allocation and hand those bytes to the client. */
    wire_put_uncompressed_chunk(&w, 4096, 4 * SAMPLE_SIZE, 4 * SAMPLE_SIZE);
    wire_buf_seal(&w);

    Chunk_t *chunk = (Chunk_t *)0xDEAD;
    int rc = Uncompressed_MRDeserialize(&chunk, &w.reader);

    mu_assert_int_eq(TSDB_ERROR, rc);
    mu_assert(chunk == NULL, "chunk must be cleared to NULL when rejected");

    wire_buf_free(&w);
}

MU_TEST(test_uncompressed_MRDeserialize_rejects_size_buffer_mismatch) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_uncompressed_chunk(&w, 1, 64 * SAMPLE_SIZE, 2 * SAMPLE_SIZE);
    wire_buf_seal(&w);

    Chunk_t *chunk = (Chunk_t *)0xDEAD;
    int rc = Uncompressed_MRDeserialize(&chunk, &w.reader);

    mu_assert_int_eq(TSDB_ERROR, rc);
    mu_assert(chunk == NULL, "chunk must be cleared to NULL when rejected");

    wire_buf_free(&w);
}

MU_TEST(test_uncompressed_MRDeserialize_rejects_truncated_payload) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, 1000);               // base_timestamp
    wire_put_ll(&w, 1);                  // num_samples
    wire_put_ll(&w, SAMPLE_SIZE);        // size
    wire_put_ll(&w, (long long)1 << 40); // sample buffer length, with no payload behind it
    wire_buf_seal(&w);

    Chunk_t *chunk = (Chunk_t *)0xDEAD;
    int rc = Uncompressed_MRDeserialize(&chunk, &w.reader);

    mu_assert_int_eq(TSDB_ERROR, rc);
    mu_assert(chunk == NULL, "chunk must be cleared to NULL when rejected");

    wire_buf_free(&w);
}

MU_TEST(test_uncompressed_MRDeserialize_accepts_a_well_formed_chunk) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_uncompressed_chunk(&w, 2, 4 * SAMPLE_SIZE, 4 * SAMPLE_SIZE);
    wire_buf_seal(&w);

    Chunk_t *chunk = NULL;
    int rc = Uncompressed_MRDeserialize(&chunk, &w.reader);

    mu_assert_int_eq(TSDB_OK, rc);
    mu_assert(chunk != NULL, "a well-formed chunk must still be accepted");

    Uncompressed_FreeChunk(chunk);
    wire_buf_free(&w);
}

/* ---------------------------------------------------------------- series record -------------- */

static SeriesRecord *wire_deserialize_series(WireBuf *w) {
    MRError *error = NULL;
    return (SeriesRecord *)SeriesRecord_Deserialize(&w->reader, &error);
}

MU_TEST(test_seriesRecord_rejects_truncated_header_without_leaking_error) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_buf_seal(&w); // no chunk type: LibMR reports a static buffer-read error

    MRError *error = NULL;
    SeriesRecord *record = (SeriesRecord *)SeriesRecord_Deserialize(&w.reader, &error);

    mu_assert(record != NULL, "a rejected record must not be NULL");
    mu_assert(error == NULL, "the safe fallback must not leave an error for LibMR to assert on");
    mu_assert(record->malformed, "a parent container must be able to detect the rejected child");
    mu_assert(record->keyName != NULL, "a rejected record must carry a non-NULL keyName");
    mu_assert(record->funcs != NULL, "a rejected record must carry a usable chunk class");

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_rejects_unknown_chunk_type) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, 12345); // chunkType: GetChunkClass() has no class for this
    wire_put_str(&w, "key");
    wire_put_ll(&w, 0); // labelsCount
    wire_put_ll(&w, 1); // chunkCount
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a rejected record must not be NULL: LibMR dereferences it");
    mu_assert_int_eq(0, (int)record->chunkCount);
    mu_assert_int_eq(0, (int)record->labelsCount);
    mu_assert(record->funcs != NULL, "a rejected record must carry a usable chunk class");
    mu_assert(record->keyName != NULL, "a rejected record must carry a non-NULL keyName");

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_rejects_zero_length_key_name) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, CHUNK_REGULAR);
    wire_put_buf(&w, "", 0); // zero-length field: `len - 1` would underflow to SIZE_MAX
    wire_put_ll(&w, 0);
    wire_put_ll(&w, 0);
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a rejected record must not be NULL");
    mu_assert_int_eq(0, (int)record->labelsCount);
    mu_assert_int_eq(0, (int)record->chunkCount);

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_rejects_oversized_labels_count) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, CHUNK_REGULAR);
    wire_put_str(&w, "key");
    wire_put_ll(&w, TS_MAX_LABELS_COUNT + 1); // beyond what series_rdb_load() accepts
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a rejected record must not be NULL");
    mu_assert_int_eq(0, (int)record->labelsCount);
    mu_assert_int_eq(0, (int)record->chunkCount);

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_rejects_negative_counts) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, CHUNK_REGULAR);
    wire_put_str(&w, "key");
    wire_put_ll(&w, -1); // would become a huge size_t
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a rejected record must not be NULL");
    mu_assert_int_eq(0, (int)record->labelsCount);

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_rejects_truncated_labels) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, CHUNK_REGULAR);
    wire_put_str(&w, "key");
    wire_put_ll(&w, 4); // labelsCount, but only one label follows
    wire_put_str(&w, "label");
    wire_put_str(&w, "value");
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a rejected record must not be NULL");
    mu_assert_int_eq(0, (int)record->labelsCount);
    mu_assert_int_eq(0, (int)record->chunkCount);

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_rejects_chunk_count_past_buffer) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, CHUNK_REGULAR);
    wire_put_str(&w, "key");
    wire_put_ll(&w, 0);       // labelsCount
    wire_put_ll(&w, 1 << 20); // chunkCount, with no chunks behind it
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a rejected record must not be NULL");
    mu_assert_int_eq(0, (int)record->chunkCount);

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_seriesRecord_accepts_a_well_formed_record) {
    WireStubs saved = wire_install_stubs();

    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, CHUNK_REGULAR);
    wire_put_str(&w, "key");
    wire_put_ll(&w, 1); // labelsCount
    wire_put_str(&w, "label");
    wire_put_str(&w, "value");
    wire_put_ll(&w, 1); // chunkCount
    wire_put_uncompressed_chunk(&w, 2, 4 * SAMPLE_SIZE, 4 * SAMPLE_SIZE);
    wire_buf_seal(&w);

    SeriesRecord *record = wire_deserialize_series(&w);

    mu_assert(record != NULL, "a well-formed record must be accepted");
    mu_assert_int_eq(1, (int)record->labelsCount);
    mu_assert_int_eq(1, (int)record->chunkCount);
    mu_assert(record->chunks[0] != NULL, "the chunk must have been decoded");

    SeriesRecord_ObjectFree(record);
    mu_assert_int_eq(0, (int)wire_live_strings);

    wire_buf_free(&w);
    wire_restore_stubs(saved);
}

MU_TEST(test_stringRecord_rejects_truncated_payload) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, 1 << 20);
    wire_buf_seal(&w);
    MRError *error = NULL;
    StringRecord *record = StringRecord_Deserialize(&w.reader, &error);
    mu_assert(record && record->str == NULL && record->len == 0,
              "truncated string payload must produce an empty record");
    mu_assert(error == NULL, "error must be cleared for the parent record");
    free(record->str);
    free(record);
    wire_buf_free(&w);
}

MU_TEST(test_mapRecord_rejects_count_past_buffer) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, LLONG_MAX); // would request an impossible pre-allocation without the cap
    wire_buf_seal(&w);
    MRError *error = NULL;
    MapRecord *record = MapRecord_Deserialize(&w.reader, &error);
    mu_assert(record && record->malformed, "oversized map count must be rejected");
    mu_assert(error == NULL, "error must be cleared for the parent record");
    array_free(record->records);
    free(record);
    wire_buf_free(&w);
}

MU_TEST(test_listRecord_rejects_count_past_buffer) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_ll(&w, LLONG_MAX); // would request an impossible pre-allocation without the cap
    wire_buf_seal(&w);
    MRError *error = NULL;
    ListRecord *record = ListRecord_Deserialize(&w.reader, &error);
    mu_assert(record && record->malformed, "oversized list count must be rejected");
    mu_assert(error == NULL, "error must be cleared for the parent record");
    array_free(record->records);
    free(record);
    wire_buf_free(&w);
}

MU_TEST(test_queryPredicates_second_pass_rejects_truncated_tail) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_str(&w, "user");
    wire_put_ll(&w, 0);
    wire_put_ll(&w, 0);
    wire_put_ll(&w, 0); // limitLabelsSize
    wire_put_ll(&w, 0); // startTimestamp
    wire_put_ll(&w, 0); // endTimestamp
    wire_put_ll(&w, 0); // latest
    wire_put_ll(&w, 0); // resp3 on pass one, numAggClasses on pass two
    wire_buf_seal(&w);
    WireStubs saved = wire_install_stubs();
    MRError *error = NULL;
    void *record = QueryPredicates_ArgDeserialize(&w.reader, &error);
    mu_assert(record == NULL, "the second pass must reject a truncated tail");
    mu_assert(error == NULL, "reader error must be cleared before returning");
    mu_assert_int_eq(0, (int)wire_live_strings);
    wire_restore_stubs(saved);
    wire_buf_free(&w);
}

MU_TEST(test_queryPredicates_rejects_oversized_limit_labels) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_str(&w, "user");
    wire_put_ll(&w, 0); // predicate count
    wire_put_ll(&w, 0); // withLabels
    wire_put_ll(&w, LIMIT_LABELS_SIZE + 1);
    wire_put_ll(&w, 0); // startTimestamp
    wire_put_ll(&w, 0); // endTimestamp
    wire_put_ll(&w, 0); // latest (old format omits resp3)
    for (int i = 0; i < LIMIT_LABELS_SIZE + 1; i++) {
        wire_put_str(&w, "label");
    }
    wire_put_empty_query_tail(&w);
    wire_buf_seal(&w);
    WireStubs saved = wire_install_stubs();
    MRError *error = NULL;
    void *record = QueryPredicates_ArgDeserialize(&w.reader, &error);
    mu_assert(record == NULL, "limit label count above the cap must be rejected");
    mu_assert_int_eq(0, (int)wire_live_strings);
    wire_restore_stubs(saved);
    wire_buf_free(&w);
}

MU_TEST(test_queryPredicates_rejects_limit_labels_before_narrowing) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_str(&w, "user");
    wire_put_ll(&w, 0);     // predicate count
    wire_put_ll(&w, 0);     // withLabels
    wire_put_ll(&w, 65536); // would narrow to zero in the unsigned-short field
    wire_put_ll(&w, 0);     // startTimestamp
    wire_put_ll(&w, 0);     // endTimestamp
    wire_put_ll(&w, 0);     // latest (old format omits resp3)
    wire_put_empty_query_tail(&w);
    wire_buf_seal(&w);
    WireStubs saved = wire_install_stubs();
    MRError *error = NULL;
    void *record = QueryPredicates_ArgDeserialize(&w.reader, &error);
    mu_assert(record == NULL, "limit label count must be checked before narrowing");
    mu_assert_int_eq(0, (int)wire_live_strings);
    wire_restore_stubs(saved);
    wire_buf_free(&w);
}

MU_TEST(test_queryPredicates_rejects_oversized_predicate_count) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_str(&w, "user");
    wire_put_ll(&w, LLONG_MAX); // predicate count
    wire_put_ll(&w, 0);         // withLabels
    wire_put_ll(&w, 0);         // limitLabelsSize
    wire_put_ll(&w, 0);         // startTimestamp
    wire_put_ll(&w, 0);         // endTimestamp
    wire_put_ll(&w, 0);         // latest
    wire_put_ll(&w, 0);         // resp3
    wire_buf_seal(&w);
    WireStubs saved = wire_install_stubs();
    MRError *error = NULL;
    void *record = QueryPredicates_ArgDeserialize(&w.reader, &error);
    mu_assert(record == NULL, "oversized predicate count must be rejected");
    mu_assert_int_eq(0, (int)wire_live_strings);
    wire_restore_stubs(saved);
    wire_buf_free(&w);
}

MU_TEST(test_queryPredicates_rejects_negative_value_count) {
    WireBuf w;
    wire_buf_init(&w);
    wire_put_str(&w, "user");
    wire_put_ll(&w, 1); // predicate count
    wire_put_ll(&w, 0); // withLabels
    wire_put_ll(&w, 0); // limitLabelsSize
    wire_put_ll(&w, 0); // startTimestamp
    wire_put_ll(&w, 0); // endTimestamp
    wire_put_ll(&w, 0); // latest
    wire_put_ll(&w, 0); // resp3
    wire_put_ll(&w, 0); // predicate type
    wire_put_str(&w, "label");
    wire_put_ll(&w, -1); // valueListCount
    wire_buf_seal(&w);
    WireStubs saved = wire_install_stubs();
    MRError *error = NULL;
    void *record = QueryPredicates_ArgDeserialize(&w.reader, &error);
    mu_assert(record == NULL, "negative value count must be rejected");
    mu_assert_int_eq(0, (int)wire_live_strings);
    wire_restore_stubs(saved);
    wire_buf_free(&w);
}

MU_TEST_SUITE(libmr_wire_deserialize_test_suite) {
    MU_RUN_TEST(test_recordTypeFromObjectType_rejects_non_records_and_null_decoders);
    MU_RUN_TEST(test_stringRecord_rejects_truncated_payload);
    MU_RUN_TEST(test_mapRecord_rejects_count_past_buffer);
    MU_RUN_TEST(test_listRecord_rejects_count_past_buffer);
    MU_RUN_TEST(test_queryPredicates_second_pass_rejects_truncated_tail);
    MU_RUN_TEST(test_queryPredicates_rejects_oversized_limit_labels);
    MU_RUN_TEST(test_queryPredicates_rejects_limit_labels_before_narrowing);
    MU_RUN_TEST(test_queryPredicates_rejects_oversized_predicate_count);
    MU_RUN_TEST(test_queryPredicates_rejects_negative_value_count);
    MU_RUN_TEST(test_ownedBufferFrom_rejects_declared_length_past_buffer);
    MU_RUN_TEST(test_ownedBufferFrom_reads_a_well_formed_buffer);
    MU_RUN_TEST(test_uncompressed_MRDeserialize_rejects_num_samples_past_buffer);
    MU_RUN_TEST(test_uncompressed_MRDeserialize_rejects_size_buffer_mismatch);
    MU_RUN_TEST(test_uncompressed_MRDeserialize_rejects_truncated_payload);
    MU_RUN_TEST(test_uncompressed_MRDeserialize_accepts_a_well_formed_chunk);
    MU_RUN_TEST(test_seriesRecord_rejects_truncated_header_without_leaking_error);
    MU_RUN_TEST(test_seriesRecord_rejects_unknown_chunk_type);
    MU_RUN_TEST(test_seriesRecord_rejects_zero_length_key_name);
    MU_RUN_TEST(test_seriesRecord_rejects_oversized_labels_count);
    MU_RUN_TEST(test_seriesRecord_rejects_negative_counts);
    MU_RUN_TEST(test_seriesRecord_rejects_truncated_labels);
    MU_RUN_TEST(test_seriesRecord_rejects_chunk_count_past_buffer);
    MU_RUN_TEST(test_seriesRecord_accepts_a_well_formed_record);
}
