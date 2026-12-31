#include "libmr_integration.h"

#include "LibMR/src/mr.h"
#include "LibMR/src/record.h"
#include "common.h"
#include "consts.h"
#include "generic_chunk.h"
#include "indexer.h"
#include "module.h"
#include "query_language.h"
#include "tsdb.h"
#include <math.h>
#include "reply.h"

#include "RedisModulesSDK/redismodule.h"
#include "rmutil/alloc.h"

#include "LibMR/deps/hiredis/hiredis.h"

#define SeriesRecordName "SeriesRecord"

static Record NullRecord;
static MRRecordType *NullRecordType = NULL;
static MRRecordType *StringRecordType = NULL;
static MRRecordType *ListRecordType = NULL;
static MRRecordType *SeriesRecordType = NULL;
static MRRecordType *LongRecordType = NULL;
static MRRecordType *DoubleRecordType = NULL;
static MRRecordType *MapRecordType = NULL;
static MRRecordType *SlotRangesRecordType = NULL;
static MRRecordType *SeriesListRecordType = NULL;
static MRRecordType *StringListRecordType = NULL;

static void QueryPredicates_FreeUserName(QueryPredicates_Arg *predicate_list) {
    if (predicate_list->userName) {
        RedisModule_FreeString(NULL, predicate_list->userName);
        predicate_list->userName = NULL;
    }
}

static void QueryPredicates_FreeLimitLabels(QueryPredicates_Arg *predicate_list) {
    if (!predicate_list->limitLabels) {
        return;
    }
    for (int i = 0; i < predicate_list->limitLabelsSize; i++) {
        if (predicate_list->limitLabels[i]) {
            RedisModule_FreeString(NULL, predicate_list->limitLabels[i]);
        }
    }
    free(predicate_list->limitLabels);
    predicate_list->limitLabels = NULL;
    predicate_list->limitLabelsSize = 0;
}

static Record *GetNullRecord() {
    return &NullRecord;
}

MRRecordType *GetMapRecordType() {
    return MapRecordType;
}

MRRecordType *GetListRecordType() {
    return ListRecordType;
}

MRRecordType *GetSeriesRecordType() {
    return SeriesRecordType;
}

MRRecordType *GetSlotRangesRecordType() {
    return SlotRangesRecordType;
}

MRRecordType *GetSeriesListRecordType() {
    return SeriesListRecordType;
}

MRRecordType *GetStringListRecordType() {
    return StringListRecordType;
}

void QueryPredicates_ObjectFree(void *arg) {
    QueryPredicates_Arg *predicate_list = arg;

    if (__atomic_sub_fetch(&predicate_list->refCount, 1, __ATOMIC_RELAXED) > 0) {
        return;
    }

    QueryPredicateList_Free(predicate_list->predicates);
    QueryPredicates_FreeLimitLabels(predicate_list);
    QueryPredicates_FreeUserName(predicate_list);
    free(predicate_list);
}

static void *QueryPredicates_Duplicate(void *arg) {
    QueryPredicates_Arg *queryArg = (QueryPredicates_Arg *)arg;
    __atomic_add_fetch(&queryArg->refCount, 1, __ATOMIC_RELAXED);
    return arg;
}

static Record *DoubleRecord_Create(double val);
static void DoubleRecord_Free(void *base);
static void DoubleRecord_Add(Record *base, Record *element);
static void *DoubleRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void DoubleRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error);
static void DoubleRecord_SendReply(RedisModuleCtx *rctx, void *record);
static Record *LongRecord_Create(long val);
static void ListRecord_Free(void *base);
static void ListRecord_Add(Record *base, Record *element);
static void *ListRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void ListRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error);
static void ListRecord_SendReply(RedisModuleCtx *rctx, void *record);
static void MapRecord_Free(void *base);
static void MapRecord_Add(Record *base, Record *element);
static void *MapRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void MapRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error);
static void MapRecord_SendReply(RedisModuleCtx *rctx, void *record);
static void StringRecord_Free(void *base);
static void StringRecord_Serialize(WriteSerializationCtx *sctx, void *base, MRError **error);
static void *StringRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void StringRecord_SendReply(RedisModuleCtx *rctx, void *r);
static void NullRecord_SendReply(RedisModuleCtx *rctx, void *base);
static void NullRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error);
static void *NullRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void NullRecord_Free(void *base);
static void DoubleRecord_Free(void *arg);
static void DoubleRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error);
static void *DoubleRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void DoubleRecord_SendReply(RedisModuleCtx *rctx, void *r);
static void LongRecord_Free(void *arg);
static void LongRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error);
static void *LongRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error);
static void LongRecord_SendReply(RedisModuleCtx *rctx, void *r);

// Internal command records
static Record *SlotRangesRecord_Create(RedisModuleSlotRangeArray *slotRanges);
static void SlotRangesRecord_Free(void *base);
static Record *SeriesListRecord_Create(ARR(Series *) seriesList, size_t numAggClasses);
static void SeriesListRecord_Free(void *base);
static Record *StringListRecord_Create(ARR(RedisModuleString *) stringList);
static void StringListRecord_Free(void *base);

static Record *RedisStringRecord_Create(RedisModuleString *str);
static bool MR_RecordWasRejected(MRRecordType *recordType, Record *record);

MRRecordType *MR_RecordTypeFromObjectType(MRObjectType *objectType,
                                          MRRecordType *const *recordTypes,
                                          size_t numRecordTypes) {
    for (size_t i = 0; i < numRecordTypes; ++i) {
        MRRecordType *recordType = recordTypes[i];
        if (recordType && objectType == &recordType->type) {
            return recordType->type.deserialize ? recordType : NULL;
        }
    }
    return NULL;
}

/* LibMR's record decoder assumes the wire ID is registered and asserts if the
 * record payload decoder reports an error. Validate the header and handle both
 * cases here so malformed inter-shard data cannot reach those assumptions. */
static Record *MR_RecordDeserializeSafe(ReaderSerializationCtx *sctx, MRError **error) {
    ReaderSerializationCtx header = *sctx;
    const long long id = MR_SerializationCtxReadLongLong(&header, error);
    if (unlikely(*error || id < 0)) {
        return NULL;
    }

    MRObjectType *objectType = MR_GetObjectType((size_t)id);
    if (unlikely(!objectType)) {
        return NULL;
    }

    *sctx = header;
    MRRecordType *recordTypes[] = { ListRecordType,      MapRecordType,        StringRecordType,
                                    NullRecordType,      SeriesRecordType,     LongRecordType,
                                    DoubleRecordType,    SlotRangesRecordType, SeriesListRecordType,
                                    StringListRecordType };
    MRRecordType *recordType = MR_RecordTypeFromObjectType(
        objectType, recordTypes, sizeof(recordTypes) / sizeof(*recordTypes));
    if (unlikely(!recordType)) {
        return NULL;
    }
    Record *record = recordType->type.deserialize(sctx, error);
    if (unlikely(*error || !record)) {
        if (record) {
            record->recordType = recordType;
            MR_RecordFree(record);
        }
        return NULL;
    }
    record->recordType = recordType;
    if (unlikely(MR_RecordWasRejected(recordType, record))) {
        MR_RecordFree(record);
        return NULL;
    }
    return record;
}

static void MR_RecordClearDeserializeError(MRError **error) {
    if (error && *error) {
        MR_ErrorFree(*error);
        *error = NULL;
    }
}

static bool MR_RecordWasRejected(MRRecordType *recordType, Record *record) {
    if (recordType == StringRecordType) {
        return ((StringRecord *)record)->str == NULL;
    }
    if (recordType == ListRecordType) {
        return ((ListRecord *)record)->malformed;
    }
    if (recordType == MapRecordType) {
        return ((MapRecord *)record)->malformed;
    }
    if (recordType == SeriesRecordType) {
        return ((SeriesRecord *)record)->malformed;
    }
    return false;
}

static void SerializationCtxWriteRedisString(WriteSerializationCtx *sctx,
                                             const RedisModuleString *arg,
                                             MRError **error);

static void QueryPredicates_ArgSerialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    QueryPredicates_Arg *predicate_list = arg;
    /* Client username for ACL (empty string = default user). Retained on main thread like
     * limitLabels. */
    if (predicate_list->userName) {
        SerializationCtxWriteRedisString(sctx, predicate_list->userName, error);
    } else {
        /* For empty string, we write a single byte of 0. */
        MR_SerializationCtxWriteBuffer(sctx, "", 1, error);
    }
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->predicates->count, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->withLabels, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->limitLabelsSize, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->startTimestamp, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->endTimestamp, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->latest, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->resp3, error);

    for (int i = 0; i < predicate_list->limitLabelsSize; i++) {
        SerializationCtxWriteRedisString(sctx, predicate_list->limitLabels[i], error);
    }
    for (int i = 0; i < predicate_list->predicates->count; i++) {
        // encode type
        QueryPredicate *predicate = predicate_list->predicates->list + i;
        MR_SerializationCtxWriteLongLong(sctx, predicate->type, error);

        // encode key
        SerializationCtxWriteRedisString(sctx, predicate->key, error);

        // encode values
        MR_SerializationCtxWriteLongLong(sctx, predicate->valueListCount, error);
        for (int value_index = 0; value_index < predicate->valueListCount; value_index++) {
            SerializationCtxWriteRedisString(sctx, predicate->valuesList[value_index], error);
        }
    }

    // per-shard aggregation fields
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->numAggClasses, error);
    for (size_t i = 0; i < predicate_list->numAggClasses; i++) {
        MR_SerializationCtxWriteLongLong(sctx, predicate_list->aggTypes[i], error);
    }
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->aggTimeDelta, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->aggBucketTS, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->aggEmpty, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->alignment, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->timestampAlignment, error);
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->filterByValueArgs.hasValue, error);
    if (predicate_list->filterByValueArgs.hasValue) {
        MR_SerializationCtxWriteDouble(sctx, predicate_list->filterByValueArgs.min, error);
        MR_SerializationCtxWriteDouble(sctx, predicate_list->filterByValueArgs.max, error);
    }
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->filterByTSArgs.hasValue, error);
    if (predicate_list->filterByTSArgs.hasValue) {
        MR_SerializationCtxWriteLongLong(sctx, predicate_list->filterByTSArgs.count, error);
        for (size_t i = 0; i < predicate_list->filterByTSArgs.count; i++) {
            MR_SerializationCtxWriteLongLong(sctx, predicate_list->filterByTSArgs.values[i], error);
        }
    }
    MR_SerializationCtxWriteLongLong(sctx, predicate_list->excludeEmpty, error);
}

static void SerializationCtxWriteRedisString(WriteSerializationCtx *sctx,
                                             const RedisModuleString *arg,
                                             MRError **error) {
    size_t value_len = 0;
    const char *value = RedisModule_StringPtrLen(arg, &value_len);
    MR_SerializationCtxWriteBuffer(sctx, value, value_len + 1, error);
}

/* Returns NULL on a malformed field; every caller must treat NULL as a decode failure.
 *
 * Two wire-side hazards are handled here rather than at each call site:
 *   - mr_BufferReaderReadBuff() (LibMR deps/LibMR/src/utils/buffer.c) assigns `len` from the
 *     length declared on the wire *before* bounds-checking it, and returns NULL when the check
 *     fails. So on failure `len` is an attacker-chosen value, not a real buffer length.
 *   - SerializationCtxWriteRedisString() always writes the terminating NUL, so a well-formed
 *     field has len >= 1. A zero-length field would underflow `len - 1` to SIZE_MAX. */
static RedisModuleString *SerializationCtxReadRedisString(ReaderSerializationCtx *sctx,
                                                          MRError **error) {
    size_t len = 0;
    const char *temp = MR_SerializationCtxReadBuffer(sctx, &len, error);
    if (unlikely(temp == NULL || len == 0)) {
        return NULL;
    }
    return RedisModule_CreateString(NULL, temp, len - 1);
}

static void QueryPredicates_CleanupFailedDeserialization(QueryPredicates_Arg *predicates) {
    QueryPredicates_FreeUserName(predicates);
    if (!predicates->predicates) {
        QueryPredicates_FreeLimitLabels(predicates);
        free(predicates);
        return;
    }
    if (predicates->predicates->list) {
        for (int i = 0; i < predicates->predicates->count; i++) {
            QueryPredicate *predicate = &predicates->predicates->list[i];
            if (!predicate->key)
                break;

            if (predicate->valuesList) {
                for (int j = 0; j < predicate->valueListCount && predicate->valuesList[j]; j++) {
                    RedisModule_FreeString(NULL, predicate->valuesList[j]);
                }
                free(predicate->valuesList);
            }
            RedisModule_FreeString(NULL, predicate->key);
        }
        free(predicates->predicates->list);
    }
    free(predicates->predicates);
    QueryPredicates_FreeLimitLabels(predicates);
    free(predicates);
}

static void *QueryPredicates_ArgDeserialize_impl(ReaderSerializationCtx *sctx,
                                                 MRError **error,
                                                 bool expect_resp) {
    QueryPredicates_Arg *predicates = calloc(1, sizeof *predicates);
    predicates->shouldReturnNull = false;
    predicates->refCount = 1;
    /* Username from wire as stored; empty vs NULL is interpreted only in ApplyCtxUser().
     * QueryPredicates_ArgSerialize() writes a 1-byte buffer even for a NULL userName, so a NULL
     * here means the field itself was malformed, not that no user was set. */
    predicates->userName = SerializationCtxReadRedisString(sctx, error);
    predicates->predicates = calloc(1, sizeof *predicates->predicates);
    if (unlikely(!predicates->userName)) {
        goto err;
    }
    predicates->predicates->count = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->predicates->ref = 1;
    predicates->withLabels = MR_SerializationCtxReadLongLong(sctx, error);
    /* Validate the wire value before narrowing it to the unsigned-short field; otherwise large
     * values (for example 65536) can wrap below LIMIT_LABELS_SIZE and pass the later bounds use. */
    const long long limitLabelsSize = MR_SerializationCtxReadLongLong(sctx, error);
    if (unlikely(*error || limitLabelsSize < 0 || limitLabelsSize > LIMIT_LABELS_SIZE)) {
        goto err;
    }
    predicates->limitLabelsSize = limitLabelsSize;
    predicates->startTimestamp = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->endTimestamp = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->latest = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->resp3 = expect_resp ? MR_SerializationCtxReadLongLong(sctx, error) : false;
    // check that the value read is a boolean.
    // *error must be NULL here, as ReadLongLong checks that we do not exceed the buffer.
    if (unlikely(expect_resp && (bool)predicates->resp3 != predicates->resp3)) {
        goto err;
    }
    /* Every bail below is unconditional. Gating them on `expect_resp` made them dead code on the
     * second (expect_resp=false) pass, so a malformed record was decoded to completion there with
     * no bounds or allocation checks at all. The two passes exist only because older shards do not
     * write the resp3 field; a legitimate old-format record still parses cleanly on pass two. */
    if (unlikely(*error != NULL)) {
        goto err;
    }

    predicates->limitLabels =
        rts_try_calloc(predicates->limitLabelsSize, sizeof *predicates->limitLabels);
    if (unlikely(predicates->limitLabelsSize > 0 && !predicates->limitLabels)) {
        goto err;
    }
    for (int i = 0; i < predicates->limitLabelsSize; ++i) {
        predicates->limitLabels[i] = SerializationCtxReadRedisString(sctx, error);
        if (unlikely(*error || !predicates->limitLabels[i])) {
            goto err;
        }
    }

    /* `count` is attacker-controlled and unbounded; rts_try_calloc() returns NULL instead of
     * aborting the process the way RedisModule_Calloc does (see common.h), so an inflated count
     * fails the allocation and lands on the error path rather than taking the shard down. */
    if (unlikely(predicates->predicates->count > SIZE_MAX / sizeof *predicates->predicates->list)) {
        goto err;
    }
    predicates->predicates->list =
        rts_try_calloc(predicates->predicates->count, sizeof *predicates->predicates->list);
    if (unlikely(predicates->predicates->count > 0 && !predicates->predicates->list)) {
        goto err;
    }
    for (size_t i = 0; i < predicates->predicates->count; i++) {
        QueryPredicate *predicate = &predicates->predicates->list[i];
        // decode type
        predicate->type = MR_SerializationCtxReadLongLong(sctx, error);
        if (unlikely(*error != NULL)) {
            goto err;
        }

        // decode key
        predicate->key = SerializationCtxReadRedisString(sctx, error);
        if (unlikely(*error || !predicate->key)) {
            goto err;
        }

        // decode values
        const long long valueListCount = MR_SerializationCtxReadLongLong(sctx, error);
        if (unlikely(*error || valueListCount < 0 ||
                     (size_t)valueListCount > SIZE_MAX / sizeof *predicate->valuesList)) {
            goto err;
        }
        predicate->valueListCount = valueListCount;

        predicate->valuesList =
            rts_try_calloc(predicate->valueListCount, sizeof *predicate->valuesList);
        if (unlikely(predicate->valueListCount > 0 && !predicate->valuesList)) {
            goto err;
        }
        for (int value_index = 0; value_index < predicate->valueListCount; value_index++) {
            predicate->valuesList[value_index] = SerializationCtxReadRedisString(sctx, error);
            if (unlikely(*error || !predicate->valuesList[value_index])) {
                goto err;
            }
        }
    }

    predicates->numAggClasses = MR_SerializationCtxReadLongLong(sctx, error);
    if (predicates->numAggClasses > TS_AGG_TYPES_MAX) {
        goto err;
    }
    for (size_t i = 0; i < predicates->numAggClasses; i++) {
        predicates->aggTypes[i] = MR_SerializationCtxReadLongLong(sctx, error);
        if (predicates->aggTypes[i] <= TS_AGG_NONE || predicates->aggTypes[i] >= TS_AGG_TYPES_MAX) {
            goto err;
        }
    }
    predicates->aggTimeDelta = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->aggBucketTS = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->aggEmpty = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->alignment = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->timestampAlignment = MR_SerializationCtxReadLongLong(sctx, error);
    predicates->filterByValueArgs.hasValue = MR_SerializationCtxReadLongLong(sctx, error);
    if (predicates->filterByValueArgs.hasValue) {
        predicates->filterByValueArgs.min = MR_SerializationCtxReadDouble(sctx, error);
        predicates->filterByValueArgs.max = MR_SerializationCtxReadDouble(sctx, error);
    }
    predicates->filterByTSArgs.hasValue = MR_SerializationCtxReadLongLong(sctx, error);
    if (predicates->filterByTSArgs.hasValue) {
        predicates->filterByTSArgs.count = MR_SerializationCtxReadLongLong(sctx, error);
        if (predicates->filterByTSArgs.count > MAX_TS_VALUES_FILTER) {
            goto err;
        }
        for (size_t i = 0; i < predicates->filterByTSArgs.count; i++) {
            predicates->filterByTSArgs.values[i] = MR_SerializationCtxReadLongLong(sctx, error);
        }
    }
    predicates->excludeEmpty = MR_SerializationCtxReadLongLong(sctx, error);

    if (unlikely(*error != NULL)) {
        goto err;
    }

    return predicates;

err:
    *error = NULL;
    MR_SerializationCtxReaderRewind(sctx);
    QueryPredicates_CleanupFailedDeserialization(predicates);
    return NULL;
}

static void *QueryPredicates_ArgDeserialize(ReaderSerializationCtx *sctx, MRError **error) {
    return QueryPredicates_ArgDeserialize_impl(sctx, error, true)
               ?: QueryPredicates_ArgDeserialize_impl(sctx, error, false);
}

void QueryLabelsArg_ObjectFree(void *arg) {
    QueryLabelsArg *a = arg;
    if (__atomic_sub_fetch(&a->refCount, 1, __ATOMIC_RELAXED) > 0) {
        return;
    }
    if (a->predicates) {
        QueryPredicateList_Free(a->predicates);
    }
    if (a->userName) {
        RedisModule_FreeString(NULL, a->userName);
    }
    if (a->label) {
        RedisModule_FreeString(NULL, a->label);
    }
    free(a);
}

static void *QueryLabelsArg_Duplicate(void *arg) {
    QueryLabelsArg *a = (QueryLabelsArg *)arg;
    __atomic_add_fetch(&a->refCount, 1, __ATOMIC_RELAXED);
    return arg;
}

static void QueryLabelsArg_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    QueryLabelsArg *a = arg;
    if (a->userName) {
        SerializationCtxWriteRedisString(sctx, a->userName, error);
    } else {
        /* For empty string, we write a single byte of 0. */
        MR_SerializationCtxWriteBuffer(sctx, "", 1, error);
    }
    MR_SerializationCtxWriteLongLong(sctx, a->subtype, error);
    if (a->label) {
        SerializationCtxWriteRedisString(sctx, a->label, error);
    } else {
        MR_SerializationCtxWriteBuffer(sctx, "", 1, error);
    }
    MR_SerializationCtxWriteLongLong(sctx, a->hasFilter, error);
    if (!a->hasFilter) {
        return;
    }
    MR_SerializationCtxWriteLongLong(sctx, a->predicates->count, error);
    for (size_t i = 0; i < a->predicates->count; i++) {
        QueryPredicate *predicate = a->predicates->list + i;
        MR_SerializationCtxWriteLongLong(sctx, predicate->type, error);
        SerializationCtxWriteRedisString(sctx, predicate->key, error);
        MR_SerializationCtxWriteLongLong(sctx, predicate->valueListCount, error);
        for (size_t value_index = 0; value_index < predicate->valueListCount; value_index++) {
            SerializationCtxWriteRedisString(sctx, predicate->valuesList[value_index], error);
        }
    }
}

static void QueryLabelsArg_CleanupFailedDeserialization(QueryLabelsArg *a) {
    if (a->userName) {
        RedisModule_FreeString(NULL, a->userName);
    }
    if (a->label) {
        RedisModule_FreeString(NULL, a->label);
    }
    if (a->predicates) {
        if (a->predicates->list) {
            for (size_t i = 0; i < a->predicates->count; i++) {
                QueryPredicate *predicate = &a->predicates->list[i];
                if (!predicate->key) {
                    break;
                }
                if (predicate->valuesList) {
                    for (size_t j = 0; j < predicate->valueListCount && predicate->valuesList[j];
                         j++) {
                        RedisModule_FreeString(NULL, predicate->valuesList[j]);
                    }
                    free(predicate->valuesList);
                }
                RedisModule_FreeString(NULL, predicate->key);
            }
            free(a->predicates->list);
        }
        free(a->predicates);
    }
    free(a);
}

static void *QueryLabelsArg_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    QueryLabelsArg *a = calloc(1, sizeof(*a));
    a->refCount = 1;
    a->userName = SerializationCtxReadRedisString(sctx, error);
    a->subtype = MR_SerializationCtxReadLongLong(sctx, error);
    a->label = SerializationCtxReadRedisString(sctx, error);
    a->hasFilter = MR_SerializationCtxReadLongLong(sctx, error);
    /* QueryLabelsArg_Serialize() writes a 1-byte buffer even for a NULL userName/label, so NULL
     * here means a malformed field rather than an absent one. */
    if (*error || !a->userName || !a->label) {
        goto err;
    }
    if (!a->hasFilter) {
        return a;
    }

    a->predicates = calloc(1, sizeof(*a->predicates));
    a->predicates->ref = 1;
    a->predicates->count = MR_SerializationCtxReadLongLong(sctx, error);
    if (*error) {
        goto err;
    }
    if (a->predicates->count == 0) {
        goto err;
    }
    a->predicates->list = rts_try_calloc(a->predicates->count, sizeof(*a->predicates->list));
    if (!a->predicates->list) {
        goto err;
    }
    for (size_t i = 0; i < a->predicates->count; i++) {
        QueryPredicate *predicate = &a->predicates->list[i];
        predicate->type = MR_SerializationCtxReadLongLong(sctx, error);
        if (*error) {
            goto err;
        }
        predicate->key = SerializationCtxReadRedisString(sctx, error);
        if (*error || !predicate->key) {
            goto err;
        }
        predicate->valueListCount = MR_SerializationCtxReadLongLong(sctx, error);
        if (*error) {
            goto err;
        }
        predicate->valuesList =
            rts_try_calloc(predicate->valueListCount, sizeof(*predicate->valuesList));
        if (predicate->valueListCount && !predicate->valuesList) {
            goto err;
        }
        for (size_t value_index = 0; value_index < predicate->valueListCount; value_index++) {
            predicate->valuesList[value_index] = SerializationCtxReadRedisString(sctx, error);
            if (*error || !predicate->valuesList[value_index]) {
                goto err;
            }
        }
    }
    return a;

err:
    *error = NULL;
    QueryLabelsArg_CleanupFailedDeserialization(a);
    return NULL;
}

static Record *StringRecord_Create(char *val, size_t len);
static Record *ListRecord_Create(size_t initSize);
static Record *MapRecord_Create(size_t initSize);

static Record *RedisStringRecord_Create(RedisModuleString *str) {
    size_t len = 0;
    const char *cstr = RedisModule_StringPtrLen(str, &len);
    return StringRecord_Create(strndup(cstr, len), len);
}

Record *ListSeriesLabels_resp3(const Series *series) {
    Record *r = MapRecord_Create(series->labelsCount);

    for (int i = 0; i < series->labelsCount; i++) {
        MapRecord_Add(r, RedisStringRecord_Create(series->labels[i].key));
        MapRecord_Add(r, RedisStringRecord_Create(series->labels[i].value));
    }
    return r;
}

Record *ListSeriesLabels(const Series *series) {
    Record *r = ListRecord_Create(series->labelsCount);
    for (int i = 0; i < series->labelsCount; i++) {
        Record *internal_list = ListRecord_Create(series->labelsCount);
        ListRecord_Add(internal_list, RedisStringRecord_Create(series->labels[i].key));
        ListRecord_Add(internal_list, RedisStringRecord_Create(series->labels[i].value));
        ListRecord_Add(r, internal_list);
    }
    return r;
}

Record *ListSeriesLabelsWithLimit_rep3(const Series *series,
                                       const char *limitLabels[],
                                       RedisModuleString **rLimitLabels,
                                       uint16_t limitLabelsSize) {
    Record *r = MapRecord_Create(series->labelsCount);
    for (int i = 0; i < limitLabelsSize; i++) {
        bool found = false;
        for (int j = 0; j < series->labelsCount; ++j) {
            const char *key = RedisModule_StringPtrLen(series->labels[j].key, NULL);
            if (strcasecmp(key, limitLabels[i]) == 0) {
                MapRecord_Add(r, RedisStringRecord_Create(series->labels[j].key));
                MapRecord_Add(r, RedisStringRecord_Create(series->labels[j].value));
                found = true;
                break;
            }
        }
        if (!found) {
            MapRecord_Add(r, RedisStringRecord_Create(rLimitLabels[i]));
            MapRecord_Add(r, GetNullRecord());
        }
    }
    return r;
}

Record *ListSeriesLabelsWithLimit(const Series *series,
                                  const char *limitLabels[],
                                  RedisModuleString **rLimitLabels,
                                  uint16_t limitLabelsSize) {
    Record *r = ListRecord_Create(series->labelsCount);
    for (int i = 0; i < limitLabelsSize; i++) {
        bool found = false;
        for (int j = 0; j < series->labelsCount; ++j) {
            const char *key = RedisModule_StringPtrLen(series->labels[j].key, NULL);
            if (strcasecmp(key, limitLabels[i]) == 0) {
                Record *internal_list = ListRecord_Create(series->labelsCount);
                ListRecord_Add(internal_list, RedisStringRecord_Create(series->labels[j].key));
                ListRecord_Add(internal_list, RedisStringRecord_Create(series->labels[j].value));
                ListRecord_Add(r, internal_list);
                found = true;
                break;
            }
        }
        if (!found) {
            Record *internal_list = ListRecord_Create(series->labelsCount);
            ListRecord_Add(internal_list, RedisStringRecord_Create(rLimitLabels[i]));
            ListRecord_Add(internal_list, GetNullRecord());
            ListRecord_Add(r, internal_list);
        }
    }
    return r;
}

#define MAX_VAL_LEN 24
Record *ListWithSample(uint64_t timestamp, double value, bool resp3) {
    Record *r = ListRecord_Create(2);
    ListRecord_Add(r, LongRecord_Create(timestamp));
    if (resp3) {
        ListRecord_Add(r, DoubleRecord_Create(value));
        return r;
    } else {
        char buf[MAX_VAL_LEN];
        if (isnan(value)) {
            strcpy(buf, "NaN");
        } else {
            snprintf(buf, MAX_VAL_LEN, "%.15g", value);
        }
        ListRecord_Add(r, StringRecord_Create(strdup(buf), strlen(buf)));
    }
    return r;
}

Record *ListWithSeriesLastDatapoint(const Series *series, bool latest, bool resp3) {
    if (should_finalize_last_bucket_get(latest, series)) {
        Sample sample;
        Sample *sample_ptr = &sample;
        calculate_latest_sample(&sample_ptr, series);
        if (sample_ptr) {
            return ListWithSample(sample.timestamp, sample.value, resp3);
        }
    }

    if (SeriesGetNumSamples(series) == 0) {
        return ListRecord_Create(0);
    } else {
        return ListWithSample(series->lastTimestamp, series->lastValue, resp3);
    }
}

static void ReleaseCtxUser(RedisModuleCtx *ctx) {
    if (!API_USER_CONTEXT_SUPPORTED)
        return;
    RedisModuleUser *user = (RedisModuleUser *)RedisModule_GetContextUser(ctx);
    if (user) {
        RedisModule_FreeModuleUser(user);
        RedisModule_SetContextUser(ctx, NULL);
    }
}

// Set the context user for ACL checks. Skips allocation if the context
// already has the same user set, to avoid redundant alloc+free cycles.
static void ApplyCtxUser(RedisModuleCtx *ctx, RedisModuleString *userName) {
    RedisModuleString *currentName = NULL;
    User_Ctx_t currentUserCtx = { .user = NULL, .is_owned = false };
    if (!API_USER_CONTEXT_SUPPORTED)
        return;

    size_t len = 0;

    RedisModule_Assert(userName != NULL);
    RedisModule_StringPtrLen(userName, &len);
    RedisModule_Assert(len > 0);

    // Check if the requested user is already set on the context.
    currentUserCtx = GetUserFromContext(ctx);
    if (currentUserCtx.user) {
        currentName = RedisModule_GetUserUsername(ctx, currentUserCtx.user);
        if (currentName && RedisModule_StringCompare(currentName, userName) == 0) {
            goto _cleanup;
        }
        ReleaseCtxUser(ctx);
    }

    // Allocate and set the new user on the context
    const RedisModuleUser *user = RedisModule_GetModuleUserFromUserName(userName);
    if (user) {
        RedisModule_SetContextUser(ctx, user);
    }
_cleanup:
    FreeUser(&currentUserCtx);
    if (currentName) {
        RedisModule_FreeString(ctx, currentName);
    }
}

// LATEST is ignored for a series that is not a compaction.
#define should_finalize_last_bucket(pred, series)                                                  \
    ((pred)->latest && (series)->srcKey && (pred)->endTimestamp > (series)->lastTimestamp)

// Reject the complete query before producing any shard results. The caller
// holds the context lock and remains responsible for its resources and user.
static bool CheckShardSeriesPermissions(ExecutionCtx *rctx, RedisModuleDict *result) {
    if (CheckDictSeriesPermissions(
            rts_staticCtx, result, GetSeriesFlags_CheckForAcls | GetSeriesFlags_SilentOperation) !=
        GetSeriesResult_PermissionError) {
        return true;
    }
    const char *error = "NOPERM TSDB: current user doesn't have read permission to one or more "
                        "keys that match the specified filter";
    MR_ExecutionCtxSetError(rctx, error, strlen(error));
    return false;
}

Record *ShardSeriesMapper(ExecutionCtx *rctx, void *arg) {
    QueryPredicates_Arg *predicates = arg;

    if (predicates->shouldReturnNull) {
        return NULL;
    }
    predicates->shouldReturnNull = true;

    RedisModule_ThreadSafeContextLock(rts_staticCtx);
    ApplyCtxUser(rts_staticCtx, predicates->userName);

    RedisModuleDict *result = QueryIndex(
        rts_staticCtx, predicates->predicates->list, predicates->predicates->count, NULL);

    if (!CheckShardSeriesPermissions(rctx, result)) {
        RedisModule_FreeDict(rts_staticCtx, result);
        ReleaseCtxUser(rts_staticCtx);
        RedisModule_ThreadSafeContextUnlock(rts_staticCtx);
        return NULL;
    }

    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(result, "^", NULL, 0);
    char *currentKey;
    size_t currentKeyLen;

    Series *series;
    Record *series_list = ListRecord_Create(0);
    // Permissions were checked above while holding the same context lock.
    const GetSeriesFlags flags = GetSeriesFlags_SilentOperation;

    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, NULL)) != NULL) {
        RedisModuleKey *key;
        RedisModuleString *keyName =
            RedisModule_CreateString(rts_staticCtx, currentKey, currentKeyLen);
        const GetSeriesResult status =
            GetSeries(rts_staticCtx, keyName, &key, &series, REDISMODULE_READ, flags);

        RedisModule_FreeString(rts_staticCtx, keyName);

        if (status != GetSeriesResult_Success) {
            RedisModule_Log(rts_staticCtx,
                            REDISMODULE_LOGLEVEL_WARNING,
                            "couldn't open key or key is not a Timeseries.");
            continue;
        }

        ListRecord_Add(
            series_list,
            SeriesRecord_New(
                series, predicates->startTimestamp, predicates->endTimestamp, predicates));

        RedisModule_CloseKey(key);
    }

    RedisModule_DictIteratorStop(iter);
    RedisModule_FreeDict(rts_staticCtx, result);
    ReleaseCtxUser(rts_staticCtx);
    RedisModule_ThreadSafeContextUnlock(rts_staticCtx);

    return series_list;
}

Record *ShardMgetMapper(ExecutionCtx *rctx, void *arg) {
    QueryPredicates_Arg *predicates = arg;

    if (predicates->shouldReturnNull) {
        return NULL;
    }
    predicates->shouldReturnNull = true;

    const char **limitLabelsStr = calloc(predicates->limitLabelsSize, sizeof(char *));
    for (int i = 0; i < predicates->limitLabelsSize; i++) {
        limitLabelsStr[i] = RedisModule_StringPtrLen(predicates->limitLabels[i], NULL);
    }

    RedisModule_ThreadSafeContextLock(rts_staticCtx);
    ApplyCtxUser(rts_staticCtx, predicates->userName);

    RedisModuleDict *result = QueryIndex(
        rts_staticCtx, predicates->predicates->list, predicates->predicates->count, NULL);

    if (!CheckShardSeriesPermissions(rctx, result)) {
        RedisModule_FreeDict(rts_staticCtx, result);
        free(limitLabelsStr);
        ReleaseCtxUser(rts_staticCtx);
        RedisModule_ThreadSafeContextUnlock(rts_staticCtx);
        return NULL;
    }

    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(result, "^", NULL, 0);
    char *currentKey;
    size_t currentKeyLen;

    Series *series;
    Record *series_listOrMap;
    if (predicates->resp3) {
        series_listOrMap = MapRecord_Create(0);
    } else {
        series_listOrMap = ListRecord_Create(0);
    }

    // Permissions were checked above while holding the same context lock.
    const GetSeriesFlags flags = GetSeriesFlags_SilentOperation;

    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, NULL)) != NULL) {
        RedisModuleKey *key;
        RedisModuleString *keyName =
            RedisModule_CreateString(rts_staticCtx, currentKey, currentKeyLen);
        const GetSeriesResult status =
            GetSeries(rts_staticCtx, keyName, &key, &series, REDISMODULE_READ, flags);
        RedisModule_FreeString(rts_staticCtx, keyName);

        if (status != GetSeriesResult_Success) {
            RedisModule_Log(rts_staticCtx,
                            REDISMODULE_LOGLEVEL_WARNING,
                            "couldn't open key or key is not a Timeseries.");
            continue;
        }

        if (predicates->resp3) {
            MapRecord_Add(series_listOrMap,
                          StringRecord_Create(strndup(currentKey, currentKeyLen), currentKeyLen));
            Record *list_record = ListRecord_Create(2);
            if (predicates->withLabels) {
                ListRecord_Add(list_record, ListSeriesLabels_resp3(series));
            } else if (predicates->limitLabelsSize > 0) {
                ListRecord_Add(list_record,
                               ListSeriesLabelsWithLimit_rep3(series,
                                                              limitLabelsStr,
                                                              predicates->limitLabels,
                                                              predicates->limitLabelsSize));
            } else {
                ListRecord_Add(list_record, MapRecord_Create(0));
            }

            ListRecord_Add(
                list_record,
                ListWithSeriesLastDatapoint(series, predicates->latest, predicates->resp3));

            RedisModule_CloseKey(key);
            ListRecord_Add(series_listOrMap, list_record);
        } else {
            Record *key_record = ListRecord_Create(3);
            ListRecord_Add(key_record,
                           StringRecord_Create(strndup(currentKey, currentKeyLen), currentKeyLen));
            if (predicates->withLabels) {
                ListRecord_Add(key_record, ListSeriesLabels(series));
            } else if (predicates->limitLabelsSize > 0) {
                ListRecord_Add(key_record,
                               ListSeriesLabelsWithLimit(series,
                                                         limitLabelsStr,
                                                         predicates->limitLabels,
                                                         predicates->limitLabelsSize));
            } else {
                ListRecord_Add(key_record, ListRecord_Create(0));
            }

            ListRecord_Add(
                key_record,
                ListWithSeriesLastDatapoint(series, predicates->latest, predicates->resp3));

            RedisModule_CloseKey(key);
            ListRecord_Add(series_listOrMap, key_record);
        }
    }
    RedisModule_DictIteratorStop(iter);
    RedisModule_FreeDict(rts_staticCtx, result);
    free(limitLabelsStr);
    ReleaseCtxUser(rts_staticCtx);
    RedisModule_ThreadSafeContextUnlock(rts_staticCtx);

    return series_listOrMap;
}

Record *ShardQueryindexMapper(ExecutionCtx *rctx, void *arg) {
    QueryPredicates_Arg *predicates = arg;

    if (predicates->shouldReturnNull) {
        return NULL;
    }
    predicates->shouldReturnNull = true;

    RedisModule_ThreadSafeContextLock(rts_staticCtx);

    // The permission error is ignored.
    RedisModuleDict *result = QueryVisibleIndex(
        rts_staticCtx, predicates->predicates->list, predicates->predicates->count);

    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(result, "^", NULL, 0);
    char *currentKey;
    size_t currentKeyLen;

    Record *series_list = ListRecord_Create(0);

    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, NULL)) != NULL) {
        ListRecord_Add(series_list,
                       StringRecord_Create(strndup(currentKey, currentKeyLen), currentKeyLen));
    }
    RedisModule_DictIteratorStop(iter);
    RedisModule_FreeDict(rts_staticCtx, result);
    RedisModule_ThreadSafeContextUnlock(rts_staticCtx);

    return series_list;
}

Record *ShardQuerylabelsMapper(ExecutionCtx *rctx, void *arg) {
    QueryLabelsArg *queryArg = arg;

    if (queryArg->shouldReturnNull) {
        return NULL;
    }
    queryArg->shouldReturnNull = true;

    RedisModule_ThreadSafeContextLock(rts_staticCtx);
    ApplyCtxUser(rts_staticCtx, queryArg->userName);

    RedisModuleDict *candidates = queryArg->hasFilter
                                      ? QueryVisibleIndex(rts_staticCtx,
                                                          queryArg->predicates->list,
                                                          queryArg->predicates->count)
                                      : GetAllIndexedSeriesKeys(rts_staticCtx);

    RedisModuleDict *agg = RedisModule_CreateDict(NULL);
    QueryLabelsAggregateFromCandidates(
        rts_staticCtx, queryArg->subtype, queryArg->label, candidates, agg);

    Record *result_list = ListRecord_Create(0);
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(agg, "^", NULL, 0);
    char *currentKey;
    size_t currentKeyLen;
    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, NULL)) != NULL) {
        ListRecord_Add(result_list,
                       StringRecord_Create(strndup(currentKey, currentKeyLen), currentKeyLen));
    }
    RedisModule_DictIteratorStop(iter);

    RedisModule_FreeDict(NULL, agg);
    RedisModule_FreeDict(rts_staticCtx, candidates);
    ReleaseCtxUser(rts_staticCtx);
    RedisModule_ThreadSafeContextUnlock(rts_staticCtx);

    return result_list;
}

static MRObjectType *MR_CreateType(char *type,
                                   ObjectFree free,
                                   ObjectDuplicate dup,
                                   ObjectSerialize serialize,
                                   ObjectDeserialize deserialize) {
    MRObjectType *ret = malloc(sizeof(*ret));
    *ret = (MRObjectType){
        .type = strdup(type),
        .free = free,
        .dup = dup,
        .serialize = serialize,
        .deserialize = deserialize,
    };
    return ret;
}

static MRRecordType *MR_RecordTypeCreate(char *type,
                                         ObjectFree free,
                                         ObjectDuplicate dup,
                                         ObjectSerialize serialize,
                                         ObjectDeserialize deserialize,
                                         SendAsRedisReply sendReply,
                                         HashTag hashTag) {
    MRRecordType *ret = malloc(sizeof *ret);
    *ret = (MRRecordType){
        .type = {
            .type = strdup(type),
            .free = free,
            .dup = dup,
            .serialize = serialize,
            .deserialize = deserialize,
        },
        .sendReply = sendReply,
        .hashTag = hashTag,
    };
    return ret;
}

static Record *MR_RecordCreate(MRRecordType *type, size_t size) {
    Record *ret = malloc(size);
    ret->recordType = type;
    return ret;
}

/* Upper bound on how much a container record pre-allocates from a wire-supplied element count.
 * Beyond this the array is grown on demand, so an inflated count costs a few reallocs instead of
 * one huge allocation. */
#define MR_RECORD_MAX_INIT_CAP 1024

static size_t MR_RecordInitCap(long long wireCount) {
    if (wireCount <= 0) {
        return 0;
    }
    return wireCount < MR_RECORD_MAX_INIT_CAP ? (size_t)wireCount : MR_RECORD_MAX_INIT_CAP;
}

static void TS_INTERNAL_SLOT_RANGES(RedisModuleCtx *ctx, void *args) {
    RedisModuleSlotRangeArray *sra = RedisModule_ClusterGetLocalSlotRanges(ctx);
    if (sra == NULL) {
        // Should never happen, because this function is only called in clustered environment.
        // But to be on the safe side:
        RedisModule_ReplyWithArray(ctx, 0);
        return;
    }
    RedisModule_ReplyWithArray(ctx, sra->num_ranges);
    for (int i = 0; i < sra->num_ranges; i++) {
        RedisModule_ReplyWithArray(ctx, 2);
        RedisModule_ReplyWithLongLong(ctx, sra->ranges[i].start);
        RedisModule_ReplyWithLongLong(ctx, sra->ranges[i].end);
    }
    RedisModule_ClusterFreeSlotRanges(ctx, sra);
}

static Record *SlotRangesReplyParser(const redisReply *reply) {
    RedisModule_Assert(reply->type == REDIS_REPLY_ARRAY);
    size_t size =
        sizeof(RedisModuleSlotRangeArray) + reply->elements * sizeof(RedisModuleSlotRange);
    RedisModuleSlotRangeArray *slotRanges = malloc(size);
    slotRanges->num_ranges = reply->elements;
    for (size_t i = 0; i < slotRanges->num_ranges; i++) {
        const redisReply *range = reply->element[i];
        RedisModule_Assert(range->type == REDIS_REPLY_ARRAY && range->elements == 2);
        RedisModule_Assert(range->element[0]->type == REDIS_REPLY_INTEGER &&
                           range->element[1]->type == REDIS_REPLY_INTEGER);
        slotRanges->ranges[i].start = range->element[0]->integer;
        slotRanges->ranges[i].end = range->element[1]->integer;
    }

    return SlotRangesRecord_Create(slotRanges);
}

static InternalCommandCallbacks SlotRangesCallbacks = { .command = TS_INTERNAL_SLOT_RANGES,
                                                        .replyParser = SlotRangesReplyParser };

static void TS_INTERNAL_MRANGE_impl(RedisModuleCtx *ctx, void *args) {
    QueryPredicates_Arg *queryArg = args;

    ApplyCtxUser(ctx, queryArg->userName);
    MRangeArgs mrangeArgs;
    mrangeArgs.rangeArgs.startTimestamp = queryArg->startTimestamp;
    mrangeArgs.rangeArgs.endTimestamp = queryArg->endTimestamp;
    mrangeArgs.rangeArgs.latest = queryArg->latest;
    mrangeArgs.rangeArgs.count = -1LL;
    mrangeArgs.rangeArgs.aggregationArgs.empty = false;
    mrangeArgs.rangeArgs.aggregationArgs.timeDelta = 0;
    mrangeArgs.rangeArgs.aggregationArgs.bucketTS = BucketStartTimestamp;
    mrangeArgs.rangeArgs.aggregationArgs.numClasses = 0;
    mrangeArgs.rangeArgs.aggregationArgs.classes = NULL;
    mrangeArgs.rangeArgs.filterByValueArgs = queryArg->filterByValueArgs;
    mrangeArgs.rangeArgs.filterByTSArgs = queryArg->filterByTSArgs;
    mrangeArgs.rangeArgs.alignment = DefaultAlignment;
    mrangeArgs.rangeArgs.timestampAlignment = 0;
    mrangeArgs.rangeArgs.skipAggregation = false;
    // Include all the labels because the aggregated result might be grouped by a label (in
    // mrange_done)
    mrangeArgs.withLabels = true;
    mrangeArgs.numLimitLabels = 0;
    mrangeArgs.queryPredicates = queryArg->predicates;
    mrangeArgs.groupByLabel = NULL;
    mrangeArgs.groupByReducerArgs.aggregationClass = NULL;
    mrangeArgs.groupByReducerArgs.agg_type = TS_AGG_NONE;
    mrangeArgs.reverse = false;
    mrangeArgs.excludeEmpty = queryArg->excludeEmpty;

    AggregationClass *aggClasses[TS_AGG_TYPES_MAX] = { 0 };
    if (queryArg->numAggClasses > 0) {
        for (size_t i = 0; i < queryArg->numAggClasses; i++) {
            aggClasses[i] = GetAggClass(queryArg->aggTypes[i]);
        }
        mrangeArgs.rangeArgs.aggregationArgs.numClasses = queryArg->numAggClasses;
        mrangeArgs.rangeArgs.aggregationArgs.classes = aggClasses;
        mrangeArgs.rangeArgs.aggregationArgs.timeDelta = queryArg->aggTimeDelta;
        mrangeArgs.rangeArgs.aggregationArgs.bucketTS = queryArg->aggBucketTS;
        mrangeArgs.rangeArgs.aggregationArgs.empty = queryArg->aggEmpty;
        mrangeArgs.rangeArgs.alignment = queryArg->alignment;
        mrangeArgs.rangeArgs.timestampAlignment = queryArg->timestampAlignment;
    }

    RedisModuleDict *qi =
        QueryIndex(ctx, mrangeArgs.queryPredicates->list, mrangeArgs.queryPredicates->count, NULL);
    replyUngroupedMultiRange(ctx, qi, &mrangeArgs);
    RedisModule_FreeDict(ctx, qi);
    ReleaseCtxUser(ctx);
}

static void TS_INTERNAL_MRANGE(RedisModuleCtx *ctx, void *args) {
    TS_INTERNAL_MRANGE_impl(ctx, args);
}

// Parse one shard reply element into N Series (one per agg type).
// minNumAgg is the minimum number of Series to produce; when samples are absent the caller
// must pass the expected agg count so that empty keys keep a consistent stride in seriesList.
// Only series[0] carries labels; series[1..N-1] have key name only.
static ARR(Series *) ParseSeriesAllAggs(const redisReply *reply, size_t minNumAgg) {
    RedisModule_Assert(reply->type == REDIS_REPLY_ARRAY);
    RedisModule_Assert(reply->elements == 3); // name, labels, samples

    const redisReply *nameElement = reply->element[0];
    RedisModule_Assert(nameElement->type == REDIS_REPLY_STRING);

    CreateCtx cCtx = { 0 };
    cCtx.chunkSizeBytes = TSGlobalConfig.chunkSizeBytes;
    cCtx.options = SERIES_OPT_COMPRESSED_GORILLA;
    cCtx.duplicatePolicy = DP_NONE;

    const redisReply *labelsElement = reply->element[1];
    RedisModule_Assert(labelsElement->type == REDIS_REPLY_ARRAY);
    if (labelsElement->elements > 0) {
        static RedisModuleString *LABELS = NULL;
        if (LABELS == NULL)
            LABELS = RedisModule_CreateString(rts_staticCtx, "LABELS", 6);
        size_t argc = 1 + 2 * labelsElement->elements;
        RedisModuleString *argv[argc];
        argv[0] = LABELS;
        for (size_t i = 0; i < labelsElement->elements; i++) {
            const redisReply *labelElement = labelsElement->element[i];
            RedisModule_Assert(labelElement->type == REDIS_REPLY_ARRAY);
            RedisModule_Assert(labelElement->elements == 2);
            RedisModule_Assert(labelElement->element[0]->type == REDIS_REPLY_STRING &&
                               (labelElement->element[1]->type == REDIS_REPLY_STRING ||
                                labelElement->element[1]->type == REDIS_REPLY_NIL));
            RedisModuleString *lname = RedisModule_CreateString(
                rts_staticCtx, labelElement->element[0]->str, labelElement->element[0]->len);
            RedisModuleString *lvalue = NULL;
            if (labelElement->element[1]->type == REDIS_REPLY_STRING)
                lvalue = RedisModule_CreateString(
                    rts_staticCtx, labelElement->element[1]->str, labelElement->element[1]->len);
            argv[1 + 2 * i] = lname;
            argv[2 + 2 * i] = lvalue;
        }
        int r = parseLabelsFromArgs(argv, argc, &cCtx.labelsCount, &cCtx.labels, true);
        RedisModule_Assert(r == REDISMODULE_OK);
        for (size_t i = 1; i < argc; i++)
            if (argv[i] != NULL)
                RedisModule_FreeString(rts_staticCtx, argv[i]);
    }

    const redisReply *samplesElement = reply->element[2];
    RedisModule_Assert(samplesElement->type == REDIS_REPLY_ARRAY);

    // Detect numAgg from first sample: [ts, v0, v1, ...] → elements-1; compact [ts,val] → 1.
    // Never go below minNumAgg: empty keys must produce as many Series as populated ones so
    // mrange_done_internal's flat-list stride stays consistent.
    size_t numAgg = minNumAgg;
    if (samplesElement->elements > 0) {
        const redisReply *first = samplesElement->element[0];
        if (first->type == REDIS_REPLY_ARRAY && first->elements > 2)
            numAgg = max(first->elements - 1, minNumAgg);
    }

    // Build N Series — only series[0] carries labels.
    ARR(Series *) result = array_new(Series *, numAgg);
    for (size_t a = 0; a < numAgg; a++) {
        RedisModuleString *sname =
            RedisModule_CreateString(rts_staticCtx, nameElement->str, nameElement->len);
        if (a == 0) {
            result = array_append(result, NewSeries(sname, &cCtx));
            // cCtx.labels now owned by series[0]; clear so later iterations don't share it.
            cCtx.labels = NULL;
            cCtx.labelsCount = 0;
        } else {
            CreateCtx emptyCCtx = { .chunkSizeBytes = TSGlobalConfig.chunkSizeBytes,
                                    .options = SERIES_OPT_COMPRESSED_GORILLA,
                                    .duplicatePolicy = DP_NONE };
            result = array_append(result, NewSeries(sname, &emptyCCtx));
        }
    }

    // Compact single-sample form [ts, value] only exists for single-agg/raw.
    if (numAgg == 1 && samplesElement->elements == 2 &&
        samplesElement->element[0]->type == REDIS_REPLY_INTEGER) {
        api_timestamp_t ts = samplesElement->element[0]->integer;
        double val;
        parse_double_cstr(samplesElement->element[1]->str, samplesElement->element[1]->len, &val);
        SeriesAddSample(result[0], ts, val);
        return result;
    }

    for (size_t i = 0; i < samplesElement->elements; i++) {
        const redisReply *sampleElement = samplesElement->element[i];
        RedisModule_Assert(sampleElement->type == REDIS_REPLY_ARRAY);
        RedisModule_Assert(sampleElement->elements >= 1 + numAgg);
        RedisModule_Assert(sampleElement->element[0]->type == REDIS_REPLY_INTEGER);
        api_timestamp_t ts = sampleElement->element[0]->integer;
        for (size_t a = 0; a < numAgg; a++) {
            double val;
            // element type may appear as status string for values starting with '+'/'-'
            parse_double_cstr(
                sampleElement->element[1 + a]->str, sampleElement->element[1 + a]->len, &val);
            SeriesAddSample(result[a], ts, val);
        }
    }
    return result;
}

static Record *SeriesListReplyParser(const redisReply *reply) {
    RedisModule_Assert(reply->type == REDIS_REPLY_ARRAY);

    // First pass: determine numAgg from populated keys without allocating Series.
    // Empty keys have zero samples so they cannot reveal the agg count on their own.
    size_t numAgg = 1;
    for (size_t i = 0; i < reply->elements; i++) {
        const redisReply *el = reply->element[i];
        RedisModule_Assert(el->type == REDIS_REPLY_ARRAY && el->elements == 3);
        const redisReply *samples = el->element[2];
        if (samples->elements > 0) {
            const redisReply *first = samples->element[0];
            if (first->type == REDIS_REPLY_ARRAY && first->elements > 2) {
                size_t n = first->elements - 1;
                if (n > numAgg)
                    numAgg = n;
            }
        }
    }

    // Second pass: parse every key passing the true numAgg as the floor so empty keys
    // produce the same number of Series as populated ones, keeping the stride uniform.
    ARR(Series *) seriesList = array_new(Series *, reply->elements * numAgg);
    for (size_t i = 0; i < reply->elements; i++) {
        ARR(Series *) group = ParseSeriesAllAggs(reply->element[i], numAgg);
        for (size_t a = 0; a < array_len(group); a++)
            seriesList = array_append(seriesList, group[a]);
        array_free(group); // free wrapper only; Series pointers are now in seriesList
    }

    return SeriesListRecord_Create(seriesList, numAgg);
}

static InternalCommandCallbacks MrangeCallbacks = { .command = TS_INTERNAL_MRANGE,
                                                    .replyParser = SeriesListReplyParser };

static void TS_INTERNAL_MGET(RedisModuleCtx *ctx, void *args) {
    QueryPredicates_Arg *queryArg = args;
    ApplyCtxUser(ctx, queryArg->userName);
    MGetArgs mgetArgs;
    mgetArgs.withLabels = queryArg->withLabels;
    mgetArgs.numLimitLabels = queryArg->limitLabelsSize;
    for (int i = 0; i < mgetArgs.numLimitLabels; i++)
        mgetArgs.limitLabels[i] = queryArg->limitLabels[i];
    mgetArgs.queryPredicates = queryArg->predicates;
    mgetArgs.latest = queryArg->latest;

    RedisModuleDict *qi =
        QueryIndex(ctx, mgetArgs.queryPredicates->list, mgetArgs.queryPredicates->count, NULL);

    if (CheckDictSeriesPermissions(
            ctx, qi, GetSeriesFlags_CheckForAcls | GetSeriesFlags_SilentOperation) ==
        GetSeriesResult_PermissionError) {
        RTS_ReplyKeyPermissionsError(ctx);
        goto _cleanup;
    }

    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(qi, "^", NULL, 0);
    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
    long long replylen = 0;
    char *currentKey;
    size_t currentKeyLen;
    Series *series;

    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, NULL)) != NULL) {
        RedisModuleKey *key;
        RedisModuleString *keyName = RedisModule_CreateString(ctx, currentKey, currentKeyLen);
        // ACL permissions were already validated by CheckDictSeriesPermissions above.
        const GetSeriesResult status = GetSeries(
            ctx, keyName, &key, &series, REDISMODULE_READ, GetSeriesFlags_SilentOperation);
        RedisModule_FreeString(ctx, keyName);
        if (status != GetSeriesResult_Success)
            continue;

        RedisModule_ReplyWithArray(ctx, 3); // name, labels, sample
        RedisModule_ReplyWithStringBuffer(ctx, currentKey, currentKeyLen);
        if (mgetArgs.withLabels) {
            ReplyWithSeriesLabels(ctx, series);
        } else if (mgetArgs.numLimitLabels > 0) {
            const char *limitLabelsStr[mgetArgs.numLimitLabels];
            for (int i = 0; i < mgetArgs.numLimitLabels; i++)
                limitLabelsStr[i] = RedisModule_StringPtrLen(mgetArgs.limitLabels[i], NULL);
            ReplyWithSeriesLabelsWithLimitC(ctx, series, limitLabelsStr, mgetArgs.numLimitLabels);
        } else {
            RedisModule_ReplyWithArray(ctx, 0);
        }
        // LATEST is ignored for a series that is not a compaction.
        bool should_finalize_last_bucket = should_finalize_last_bucket_get(mgetArgs.latest, series);
        if (should_finalize_last_bucket) {
            Sample sample;
            Sample *sample_ptr = &sample;
            calculate_latest_sample(&sample_ptr, series);
            if (sample_ptr) {
                ReplyWithSample(ctx, sample.timestamp, sample.value);
            } else {
                ReplyWithSeriesLastDatapoint(ctx, series);
            }
        } else {
            ReplyWithSeriesLastDatapoint(ctx, series);
        }
        replylen++;
        RedisModule_CloseKey(key);
    }

    RedisModule_ReplySetArrayLength(ctx, replylen);
    RedisModule_DictIteratorStop(iter);

_cleanup:
    RedisModule_FreeDict(ctx, qi);
    ReleaseCtxUser(ctx);
}

static InternalCommandCallbacks MgetCallbacks = { .command = TS_INTERNAL_MGET,
                                                  .replyParser = SeriesListReplyParser };

static void TS_INTERNAL_QUERYINDEX(RedisModuleCtx *ctx, void *args) {
    QueryPredicates_Arg *queryArg = args;
    ApplyCtxUser(ctx, queryArg->userName);
    RedisModuleDict *qi =
        QueryVisibleIndex(ctx, queryArg->predicates->list, queryArg->predicates->count);
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(qi, "^", NULL, 0);

    const char *keyName;
    size_t keyNameLen;
    long long replylen = 0;

    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
    while ((keyName = RedisModule_DictNextC(iter, &keyNameLen, NULL)) != NULL) {
        RedisModule_ReplyWithStringBuffer(ctx, keyName, keyNameLen);
        replylen++;
    }
    RedisModule_ReplySetArrayLength(ctx, replylen);

    RedisModule_DictIteratorStop(iter);
    RedisModule_FreeDict(ctx, qi);
    ReleaseCtxUser(ctx);
}

static Record *StringListReplyParser(const redisReply *reply) {
    RedisModule_Assert(reply->type == REDIS_REPLY_ARRAY);
    ARR(RedisModuleString *) stringList = array_new(RedisModuleString *, reply->elements);
    for (size_t i = 0; i < reply->elements; i++) {
        redisReply *element = reply->element[i];
        RedisModule_Assert(element->type == REDIS_REPLY_STRING);
        RedisModuleString *s = RedisModule_CreateString(rts_staticCtx, element->str, element->len);
        stringList = array_append(stringList, s);
    }

    return StringListRecord_Create(stringList);
}
static InternalCommandCallbacks QueryIndexCallbacks = { .command = TS_INTERNAL_QUERYINDEX,
                                                        .replyParser = StringListReplyParser };

static void TS_INTERNAL_QUERYLABELS(RedisModuleCtx *ctx, void *args) {
    QueryLabelsArg *queryArg = args;
    ApplyCtxUser(ctx, queryArg->userName);

    RedisModuleDict *candidates =
        queryArg->hasFilter
            ? QueryVisibleIndex(ctx, queryArg->predicates->list, queryArg->predicates->count)
            : GetAllIndexedSeriesKeys(ctx);

    // Aggregate into a dict (shared with the non-cluster path) so per-shard duplicates
    // (e.g. a label shared by many series) are collapsed before crossing the wire.
    RedisModuleDict *agg = RedisModule_CreateDict(NULL);
    QueryLabelsAggregateFromCandidates(ctx, queryArg->subtype, queryArg->label, candidates, agg);

    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(agg, "^", NULL, 0);
    char *currentKey;
    size_t currentKeyLen;
    long long replylen = 0;
    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, NULL)) != NULL) {
        RedisModule_ReplyWithStringBuffer(ctx, currentKey, currentKeyLen);
        replylen++;
    }
    RedisModule_DictIteratorStop(iter);
    RedisModule_ReplySetArrayLength(ctx, replylen);

    RedisModule_FreeDict(NULL, agg);
    RedisModule_FreeDict(ctx, candidates);
    ReleaseCtxUser(ctx);
}

static InternalCommandCallbacks QueryLabelsCallbacks = { .command = TS_INTERNAL_QUERYLABELS,
                                                         .replyParser = StringListReplyParser };

static bool mr_initialized = false;

bool LibMR_IsInitialized() {
    return mr_initialized;
}

int LibMR_ResizeExecutionThreadPoolIfUnstarted(long long numThreads) {
    return MR_ResizeExecutionThreadPoolIfUnstarted(numThreads);
}

int register_mr(RedisModuleCtx *ctx, long long numThreads) {
    if (MR_Init(ctx, numThreads, TSGlobalConfig.password, TSGlobalConfig.topologyEvents) !=
        REDISMODULE_OK) {
        RedisModule_Log(ctx, REDISMODULE_LOGLEVEL_WARNING, "Failed to init LibMR. aborting...");
        return REDISMODULE_ERR;
    }

    // TODO: free the types later.

    MRObjectType *QueryPredicatesType = MR_CreateType("QueryPredicatesType",
                                                      QueryPredicates_ObjectFree,
                                                      QueryPredicates_Duplicate,
                                                      QueryPredicates_ArgSerialize,
                                                      QueryPredicates_ArgDeserialize);

    if (MR_RegisterObject(QueryPredicatesType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    MRObjectType *QueryLabelsArgType = MR_CreateType("QueryLabelsArgType",
                                                     QueryLabelsArg_ObjectFree,
                                                     QueryLabelsArg_Duplicate,
                                                     QueryLabelsArg_Serialize,
                                                     QueryLabelsArg_Deserialize);

    if (MR_RegisterObject(QueryLabelsArgType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    ListRecordType = MR_RecordTypeCreate("ListRecord",
                                         ListRecord_Free,
                                         NULL,
                                         ListRecord_Serialize,
                                         ListRecord_Deserialize,
                                         ListRecord_SendReply,
                                         NULL);

    if (MR_RegisterRecord(ListRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    MapRecordType = MR_RecordTypeCreate("MapRecord",
                                        MapRecord_Free,
                                        NULL,
                                        MapRecord_Serialize,
                                        MapRecord_Deserialize,
                                        MapRecord_SendReply,
                                        NULL);

    if (MR_RegisterRecord(MapRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    StringRecordType = MR_RecordTypeCreate("StringRecord",
                                           StringRecord_Free,
                                           NULL,
                                           StringRecord_Serialize,
                                           StringRecord_Deserialize,
                                           StringRecord_SendReply,
                                           NULL);

    if (MR_RegisterRecord(StringRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    NullRecordType = MR_RecordTypeCreate("NullRecord",
                                         NullRecord_Free,
                                         NULL,
                                         NullRecord_Serialize,
                                         NullRecord_Deserialize,
                                         NullRecord_SendReply,
                                         NULL);

    if (MR_RegisterRecord(NullRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    NullRecord.recordType = NullRecordType;

    SeriesRecordType = MR_RecordTypeCreate(SeriesRecordName,
                                           SeriesRecord_ObjectFree,
                                           NULL,
                                           SeriesRecord_Serialize,
                                           SeriesRecord_Deserialize,
                                           SeriesRecord_SendReply,
                                           NULL);

    if (MR_RegisterRecord(SeriesRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    LongRecordType = MR_RecordTypeCreate("LongRecord",
                                         LongRecord_Free,
                                         NULL,
                                         LongRecord_Serialize,
                                         LongRecord_Deserialize,
                                         LongRecord_SendReply,
                                         NULL);

    if (MR_RegisterRecord(LongRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    DoubleRecordType = MR_RecordTypeCreate("DoubleRecord",
                                           DoubleRecord_Free,
                                           NULL,
                                           DoubleRecord_Serialize,
                                           DoubleRecord_Deserialize,
                                           DoubleRecord_SendReply,
                                           NULL);

    if (MR_RegisterRecord(DoubleRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    SlotRangesRecordType = MR_RecordTypeCreate(
        "SlotRangesRecord", SlotRangesRecord_Free, NULL, NULL, NULL, NULL, NULL);
    if (MR_RegisterRecord(SlotRangesRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    SeriesListRecordType = MR_RecordTypeCreate(
        "SeriesListRecord", SeriesListRecord_Free, NULL, NULL, NULL, NULL, NULL);
    if (MR_RegisterRecord(SeriesListRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    StringListRecordType = MR_RecordTypeCreate(
        "StringListRecord", StringListRecord_Free, NULL, NULL, NULL, NULL, NULL);
    if (MR_RegisterRecord(StringListRecordType) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
    }

    MR_RegisterReader("ShardSeriesMapper", ShardSeriesMapper, QueryPredicatesType);
    MR_RegisterInternalCommand(
        "TS.INTERNAL_SLOT_RANGES", &SlotRangesCallbacks, QueryPredicatesType);
    MR_RegisterInternalCommand("TS.INTERNAL_MRANGE", &MrangeCallbacks, QueryPredicatesType);
    MR_RegisterInternalCommand("TS.INTERNAL_MGET", &MgetCallbacks, QueryPredicatesType);
    MR_RegisterInternalCommand("TS.INTERNAL_QUERYINDEX", &QueryIndexCallbacks, QueryPredicatesType);
    MR_RegisterInternalCommand(
        "TS.INTERNAL_QUERYLABELS", &QueryLabelsCallbacks, QueryLabelsArgType);

    MR_RegisterReader("ShardMgetMapper", ShardMgetMapper, QueryPredicatesType);

    MR_RegisterReader("ShardQueryindexMapper", ShardQueryindexMapper, QueryPredicatesType);

    MR_RegisterReader("ShardQuerylabelsMapper", ShardQuerylabelsMapper, QueryLabelsArgType);
    mr_initialized = true;

    return REDISMODULE_OK;
}

bool IsMRCluster() {
    return MR_ClusterIsInClusterMode();
}

static void StringRecord_Free(void *base) {
    StringRecord *record = (StringRecord *)base;
    free(record->str);
    free(record);
}

static void StringRecord_Serialize(WriteSerializationCtx *sctx, void *base, MRError **error) {
    StringRecord *r = (StringRecord *)base;
    /* str is NULL for the empty record StringRecord_Deserialize() returns on malformed input. */
    MR_SerializationCtxWriteBuffer(sctx, r->str ? r->str : "", r->str ? r->len : 0, error);
}

/* A record deserializer must never return NULL: LibMR's MR_RecordDeSerialize()
 * (deps/LibMR/src/record.c) writes r->recordType through the returned pointer without checking it.
 * So a malformed record is reported as an empty record of the expected type instead - the message
 * contributes no data and every consumer stays on well-defined memory. */
static void *StringRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    size_t size = 0;
    const char *temp = MR_SerializationCtxReadBuffer(sctx, &size, error);
    /* On an out-of-bounds read the reader returns NULL but still reports the length declared on the
     * wire (LibMR deps/LibMR/src/utils/buffer.c), so `size` cannot be trusted unless temp != NULL.
     */
    if (unlikely(temp == NULL)) {
        MR_RecordClearDeserializeError(error);
        return StringRecord_Create(NULL, 0);
    }
    char *temp1 = rts_try_alloc(size > 0 ? size : 1);
    if (unlikely(temp1 == NULL)) {
        return StringRecord_Create(NULL, 0);
    }
    memcpy(temp1, temp, size);
    return StringRecord_Create(temp1, size);
}

static char *StringRecordGet(Record *base, size_t *len) {
    StringRecord *r = (StringRecord *)base;
    if (len) {
        *len = r->len;
    }
    return r->str;
}

static void StringRecord_SendReply(RedisModuleCtx *rctx, void *r) {
    size_t listLen;
    char *str = StringRecordGet(r, &listLen);
    /* str is NULL for the empty record StringRecord_Deserialize() returns on malformed input. */
    RedisModule_ReplyWithStringBuffer(rctx, str ? str : "", str ? listLen : 0);
}

static Record *StringRecord_Create(char *val, size_t len) {
    StringRecord *ret = (StringRecord *)MR_RecordCreate(StringRecordType, sizeof(*ret));
    ret->str = val;
    ret->len = len;
    return &ret->base;
}

static size_t MapRecord_Len(Record *base) {
    MapRecord *r = (MapRecord *)base;
    return array_len(r->records);
}

static Record *MapRecord_Get(Record *base, size_t index) {
    RedisModule_Assert(MapRecord_Len(base) > index);
    MapRecord *r = (MapRecord *)base;
    return r->records[index];
}

static void MapRecord_SendReply(RedisModuleCtx *rctx, void *record) {
    size_t mapLen = MapRecord_Len(record);
    RedisModule_ReplyWithMap(rctx, mapLen / 2);
    for (int i = 0; i < mapLen; ++i) {
        Record *r = MapRecord_Get(record, i);
        r->recordType->sendReply(rctx, r);
    }
}

Record *MapRecord_GetRecord(MapRecord *record, size_t index) {
    return array_elem(record->records, index);
}

size_t MapRecord_GetLen(MapRecord *record) {
    return array_len(record->records);
}

static Record *MapRecord_Create(size_t initSize) {
    MapRecord *ret = (MapRecord *)MR_RecordCreate(MapRecordType, sizeof(*ret));
    ret->records = array_new(Record *, initSize);
    ret->malformed = false;
    return &ret->base;
}

static void MapRecord_Free(void *base) {
    MapRecord *record = (MapRecord *)base;
    for (size_t i = 0; i < MapRecord_Len(base); ++i) {
        MR_RecordFree(record->records[i]);
    }
    array_free(record->records);
    free(record);
}

static void MapRecord_Add(Record *base, Record *element) {
    MapRecord *r = (MapRecord *)base;
    r->records = array_append(r->records, element);
}

static Record *MapRecord_Reject(Record *base, MRError **error) {
    MapRecord *record = (MapRecord *)base;
    while (array_len(record->records) > 0) {
        MR_RecordFree(array_pop(record->records));
    }
    record->malformed = true;
    MR_RecordClearDeserializeError(error);
    return base;
}

static void MapRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    MapRecord *r = (MapRecord *)arg;
    MR_SerializationCtxWriteLongLong(sctx, MapRecord_Len(arg), error);
    for (size_t i = 0; i < MapRecord_Len(arg); ++i) {
        MR_RecordSerialize(r->records[i], sctx);
    }
}

static void *MapRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    const long long size = MR_SerializationCtxReadLongLong(sctx, error);
    /* `size` is taken straight off the wire, so it is not a trustworthy element count: it bounds
     * both the pre-allocation and the decode loop. Pre-allocate only up to a sane cap (the array
     * grows on demand in MapRecord_Add) and stop decoding once the buffer runs out, which is the
     * only cross-check available - LibMR exposes no remaining-length accessor. */
    Record *r = MapRecord_Create(MR_RecordInitCap(size));
    if (unlikely(*error || size < 0)) {
        return MapRecord_Reject(r, error);
    }
    for (long long i = 0; i < size; ++i) {
        Record *element = MR_RecordDeserializeSafe(sctx, error);
        if (unlikely(!element)) {
            return MapRecord_Reject(r, error);
        }
        MapRecord_Add(r, element);
    }
    return r;
}

static size_t ListRecord_Len(Record *base) {
    ListRecord *r = (ListRecord *)base;
    return array_len(r->records);
}

static Record *ListRecord_Get(Record *base, size_t index) {
    RedisModule_Assert(ListRecord_Len(base) > index);
    ListRecord *r = (ListRecord *)base;
    return r->records[index];
}

static void ListRecord_SendReply(RedisModuleCtx *rctx, void *record) {
    size_t listLen = ListRecord_Len(record);
    RedisModule_ReplyWithArray(rctx, listLen);
    for (int i = 0; i < listLen; ++i) {
        Record *r = ListRecord_Get(record, i);
        r->recordType->sendReply(rctx, r);
    }
}

Record *ListRecord_GetRecord(ListRecord *record, size_t index) {
    return array_elem(record->records, index);
}

size_t ListRecord_GetLen(ListRecord *record) {
    return array_len(record->records);
}

static Record *ListRecord_Create(size_t initSize) {
    ListRecord *ret = (ListRecord *)MR_RecordCreate(ListRecordType, sizeof(*ret));
    ret->records = array_new(Record *, initSize);
    ret->malformed = false;
    return &ret->base;
}

static void ListRecord_Free(void *base) {
    ListRecord *record = (ListRecord *)base;
    for (size_t i = 0; i < ListRecord_Len(base); ++i) {
        MR_RecordFree(record->records[i]);
    }
    array_free(record->records);
    free(record);
}

static void ListRecord_Add(Record *base, Record *element) {
    ListRecord *r = (ListRecord *)base;
    r->records = array_append(r->records, element);
}

static Record *ListRecord_Reject(Record *base, MRError **error) {
    ListRecord *record = (ListRecord *)base;
    while (array_len(record->records) > 0) {
        MR_RecordFree(array_pop(record->records));
    }
    record->malformed = true;
    MR_RecordClearDeserializeError(error);
    return base;
}

static void ListRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    ListRecord *r = (ListRecord *)arg;
    MR_SerializationCtxWriteLongLong(sctx, ListRecord_Len(arg), error);
    for (size_t i = 0; i < ListRecord_Len(arg); ++i) {
        MR_RecordSerialize(r->records[i], sctx);
    }
}

static void *ListRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    const long long size = MR_SerializationCtxReadLongLong(sctx, error);
    /* See MapRecord_Deserialize(): the wire element count bounds neither the allocation nor the
     * loop on its own. */
    Record *r = ListRecord_Create(MR_RecordInitCap(size));
    if (unlikely(*error || size < 0)) {
        return ListRecord_Reject(r, error);
    }
    for (long long i = 0; i < size; ++i) {
        Record *element = MR_RecordDeserializeSafe(sctx, error);
        if (unlikely(!element)) {
            return ListRecord_Reject(r, error);
        }
        ListRecord_Add(r, element);
    }
    return r;
}

Record *SeriesRecord_New(Series *series,
                         timestamp_t startTimestamp,
                         timestamp_t endTimestamp,
                         const QueryPredicates_Arg *predicates) {
    SeriesRecord *out = (SeriesRecord *)MR_RecordCreate(SeriesRecordType, sizeof(*out));
    out->malformed = false;
    out->keyName = RedisModule_CreateStringFromString(NULL, series->keyName);
    if (series->options & SERIES_OPT_UNCOMPRESSED) {
        out->chunkType = CHUNK_REGULAR;
    } else {
        out->chunkType = CHUNK_COMPRESSED;
    }
    out->funcs = series->funcs;
    out->labelsCount = series->labelsCount;
    out->labels = calloc(series->labelsCount, sizeof(Label));
    for (int i = 0; i < series->labelsCount; i++) {
        out->labels[i].key = RedisModule_CreateStringFromString(NULL, series->labels[i].key);
        out->labels[i].value = RedisModule_CreateStringFromString(NULL, series->labels[i].value);
    }

    // clone chunks
    out->chunks = calloc(RedisModule_DictSize(series->chunks) + 1,
                         sizeof(Chunk_t *)); // + 1 in case of latest flag
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(series->chunks, "^", NULL, 0);
    Chunk_t *chunk = NULL;
    int index = 0;
    while (RedisModule_DictNextC(iter, NULL, &chunk)) {
        if (series->funcs->GetNumOfSample(chunk) == 0) {
            if (unlikely(series->totalSamples != 0)) { // empty chunks are being removed
                RedisModule_Log(mr_staticCtx,
                                REDISMODULE_LOGLEVEL_WARNING,
                                "Empty chunk in a non empty series is invalid");
            }
            break;
        }
        if (series->funcs->GetLastTimestamp(chunk) >= startTimestamp) {
            if (series->funcs->GetFirstTimestamp(chunk) > endTimestamp) {
                break;
            }

            out->chunks[index] = out->funcs->CloneChunk(chunk);
            index++;
        }
    }

    if (should_finalize_last_bucket(predicates, series)) {
        Sample sample;
        Sample *sample_ptr = &sample;
        calculate_latest_sample(&sample_ptr, series);
        if (sample_ptr && (sample.timestamp <= endTimestamp)) {
            out->chunks[index] = out->funcs->NewChunk(128);
            series->funcs->AddSample(out->chunks[index], &sample);
            index++;
        }
    }
    out->chunkCount = index;
    RedisModule_DictIteratorStop(iter);
    return &out->base;
}

void SeriesRecord_ObjectFree(void *record) {
    SeriesRecord *series = record;
    for (int i = 0; i < series->labelsCount; i++) {
        RedisModule_FreeString(NULL, series->labels[i].key);
        RedisModule_FreeString(NULL, series->labels[i].value);
    }
    free(series->labels);

    for (int i = 0; i < series->chunkCount; i++) {
        series->funcs->FreeChunk(series->chunks[i]);
    }

    free(series->chunks);
    RedisModule_FreeString(NULL, series->keyName);
    free(series);
}

void SeriesRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    SeriesRecord *series = (SeriesRecord *)arg;
    MR_SerializationCtxWriteLongLong(sctx, series->chunkType, error);
    SerializationCtxWriteRedisString(sctx, series->keyName, error);
    MR_SerializationCtxWriteLongLong(sctx, series->labelsCount, error);
    for (int i = 0; i < series->labelsCount; i++) {
        SerializationCtxWriteRedisString(sctx, series->labels[i].key, error);
        SerializationCtxWriteRedisString(sctx, series->labels[i].value, error);
    }

    MR_SerializationCtxWriteLongLong(sctx, series->chunkCount, error);
    for (int i = 0; i < series->chunkCount; i++) {
        series->funcs->MRSerialize(series->chunks[i], sctx);
    }
}

/* Drop everything decoded so far and return a self-consistent empty record.
 *
 * SeriesRecord_Deserialize() cannot report failure by returning NULL - LibMR's
 * MR_RecordDeSerialize() (deps/LibMR/src/record.c) writes recordType through the returned pointer
 * without a NULL check - so a rejected record becomes an empty one: no labels, no chunks, a valid
 * chunk class and a non-NULL keyName, which is what SeriesRecord_ObjectFree(),
 * SeriesRecord_SendReply() and SeriesRecord_IntoSeries() all require. */
static void *SeriesRecord_Reject(SeriesRecord *series, MRError **error) {
    series->malformed = true;
    MR_RecordClearDeserializeError(error);
    if (series->labels) {
        for (size_t i = 0; i < series->labelsCount; i++) {
            if (series->labels[i].key) {
                RedisModule_FreeString(NULL, series->labels[i].key);
            }
            if (series->labels[i].value) {
                RedisModule_FreeString(NULL, series->labels[i].value);
            }
        }
        free(series->labels);
        series->labels = NULL;
    }
    series->labelsCount = 0;

    if (series->chunks && series->funcs) {
        for (size_t i = 0; i < series->chunkCount; i++) {
            if (series->chunks[i]) {
                series->funcs->FreeChunk(series->chunks[i]);
            }
        }
    }
    free(series->chunks);
    series->chunks = NULL;
    series->chunkCount = 0;

    if (!series->keyName) {
        series->keyName = RedisModule_CreateString(NULL, "", 0);
    }
    if (!series->funcs) {
        series->chunkType = CHUNK_REGULAR;
        series->funcs = GetChunkClass(CHUNK_REGULAR);
    }
    RedisModule_Log(rts_staticCtx, "warning", "Discarded a malformed inter-shard series record");
    return &series->base;
}

void *SeriesRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    SeriesRecord *series = (SeriesRecord *)MR_RecordCreate(SeriesRecordType, sizeof(*series));
    /* MR_RecordCreate() does not zero the allocation, and the bails below can leave any field
     * unwritten, so establish the empty state up front. */
    series->keyName = NULL;
    series->funcs = NULL;
    series->labels = NULL;
    series->labelsCount = 0;
    series->chunks = NULL;
    series->chunkCount = 0;
    series->malformed = false;

    series->chunkType = MR_SerializationCtxReadLongLong(sctx, error);
    /* GetChunkClass() returns NULL for anything that is not REGULAR or COMPRESSED, and the result
     * is dereferenced below as series->funcs->MRDeserialize. */
    series->funcs = GetChunkClass(series->chunkType);
    if (unlikely(*error || !series->funcs)) {
        return SeriesRecord_Reject(series, error);
    }

    series->keyName = SerializationCtxReadRedisString(sctx, error);
    if (unlikely(*error || !series->keyName)) {
        return SeriesRecord_Reject(series, error);
    }

    /* Cap labelsCount the way series_rdb_load() does (src/rdb.c), so the two materialization paths
     * agree on what a plausible series looks like. */
    const long long labelsCount = MR_SerializationCtxReadLongLong(sctx, error);
    if (unlikely(*error || labelsCount < 0 || labelsCount > TS_MAX_LABELS_COUNT)) {
        return SeriesRecord_Reject(series, error);
    }
    series->labels = rts_try_calloc(labelsCount, sizeof(Label));
    if (unlikely(labelsCount > 0 && !series->labels)) {
        return SeriesRecord_Reject(series, error);
    }
    /* Grow labelsCount only over fully decoded entries, so the cleanup paths free exactly what was
     * allocated. */
    for (long long i = 0; i < labelsCount; i++) {
        series->labels[i].key = SerializationCtxReadRedisString(sctx, error);
        series->labels[i].value = SerializationCtxReadRedisString(sctx, error);
        series->labelsCount = i + 1;
        if (unlikely(*error || !series->labels[i].key || !series->labels[i].value)) {
            return SeriesRecord_Reject(series, error);
        }
    }

    const long long chunkCount = MR_SerializationCtxReadLongLong(sctx, error);
    if (unlikely(*error || chunkCount < 0 || (size_t)chunkCount > SIZE_MAX / sizeof(Chunk_t *))) {
        return SeriesRecord_Reject(series, error);
    }
    series->chunks = rts_try_calloc(chunkCount, sizeof(Chunk_t *));
    if (unlikely(chunkCount > 0 && !series->chunks)) {
        return SeriesRecord_Reject(series, error);
    }
    for (long long i = 0; i < chunkCount; i++) {
        if (unlikely(series->funcs->MRDeserialize(&series->chunks[i], sctx) != TSDB_OK ||
                     !series->chunks[i])) {
            return SeriesRecord_Reject(series, error);
        }
        series->chunkCount = i + 1;
    }
    return &series->base;
}

void SeriesRecord_SendReply(RedisModuleCtx *rctx, void *record) {
    SeriesRecord *series = (SeriesRecord *)record;
    RedisModule_ReplyWithArray(rctx, 3);
    RedisModule_ReplyWithString(rctx, series->keyName);
    RedisModule_ReplyWithLongLong(rctx, series->chunkCount);
    RedisModule_ReplyWithLongLong(rctx, series->labelsCount);
}

Series *SeriesRecord_IntoSeries(SeriesRecord *record) {
    CreateCtx createArgs = { 0 };
    createArgs.skipChunkCreation = true;
    Series *s = NewSeries(RedisModule_CreateStringFromString(NULL, record->keyName), &createArgs);
    s->labelsCount = record->labelsCount;
    s->labels = calloc(s->labelsCount, sizeof(Label));
    for (int i = 0; i < s->labelsCount; i++) {
        s->labels[i].key = RedisModule_CreateStringFromString(NULL, record->labels[i].key);
        s->labels[i].value = RedisModule_CreateStringFromString(NULL, record->labels[i].value);
    }
    s->funcs = record->funcs;

    Chunk_t *chunk = NULL;
    for (int chunk_index = 0; chunk_index < record->chunkCount; chunk_index++) {
        chunk = record->chunks[chunk_index];
        s->totalSamples += s->funcs->GetNumOfSample(chunk);
        dictOperator(s->chunks,
                     s->funcs->CloneChunk(chunk),
                     record->funcs->GetFirstTimestamp(chunk),
                     DICT_OP_SET);
    }
    if (chunk != NULL) {
        s->lastTimestamp = s->funcs->GetLastTimestamp(chunk);
    }
    return s;
}

static void DoubleRecord_Free(void *arg) {
    free(arg);
}

static void DoubleRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    DoubleRecord *r = (DoubleRecord *)arg;
    MR_SerializationCtxWriteDouble(sctx, r->num, error);
}

static void *DoubleRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    return DoubleRecord_Create(MR_SerializationCtxReadDouble(sctx, error));
}

static double DoubleRecordGet(Record *base) {
    RedisModule_Assert(base->recordType == DoubleRecordType);
    DoubleRecord *r = (DoubleRecord *)base;
    return r->num;
}

static void DoubleRecord_SendReply(RedisModuleCtx *rctx, void *r) {
    RedisModule_ReplyWithDouble(rctx, DoubleRecordGet(r));
}

static Record *DoubleRecord_Create(double val) {
    DoubleRecord *ret = (DoubleRecord *)MR_RecordCreate(DoubleRecordType, sizeof(*ret));
    ret->num = val;
    return &ret->base;
}

static void LongRecord_Free(void *arg) {
    free(arg);
}

static void LongRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    LongRecord *r = (LongRecord *)arg;
    MR_SerializationCtxWriteLongLong(sctx, r->num, error);
}

static void *LongRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    return LongRecord_Create(MR_SerializationCtxReadLongLong(sctx, error));
}

static long LongRecordGet(Record *base) {
    RedisModule_Assert(base->recordType == LongRecordType);
    LongRecord *r = (LongRecord *)base;
    return r->num;
}

static void LongRecord_SendReply(RedisModuleCtx *rctx, void *r) {
    RedisModule_ReplyWithLongLong(rctx, LongRecordGet(r));
}

static Record *LongRecord_Create(long val) {
    LongRecord *ret = (LongRecord *)MR_RecordCreate(LongRecordType, sizeof(*ret));
    ret->num = val;
    return &ret->base;
}

static void NullRecord_SendReply(RedisModuleCtx *rctx, void *base) {
    RedisModule_ReplyWithNull(rctx);
}

static void NullRecord_Serialize(WriteSerializationCtx *sctx, void *arg, MRError **error) {
    return;
}

static void *NullRecord_Deserialize(ReaderSerializationCtx *sctx, MRError **error) {
    return &NullRecord;
}

static void NullRecord_Free(void *base) {}

static Record *SlotRangesRecord_Create(RedisModuleSlotRangeArray *slotRanges) {
    SlotRangesRecord *result =
        (SlotRangesRecord *)MR_RecordCreate(SlotRangesRecordType, sizeof(*result));
    result->slotRanges = slotRanges;
    return &result->base;
}

static void SlotRangesRecord_Free(void *base) {
    SlotRangesRecord *record = base;
    free(record->slotRanges);
    free(record);
}

static Record *SeriesListRecord_Create(ARR(Series *) seriesList, size_t numAggClasses) {
    SeriesListRecord *result =
        (SeriesListRecord *)MR_RecordCreate(SeriesListRecordType, sizeof(*result));
    result->seriesList = seriesList;
    result->numAggClasses = numAggClasses;
    return &result->base;
}

static void SeriesListRecord_Free(void *base) {
    SeriesListRecord *record = base;
    array_free_ex(record->seriesList, FreeSeries(*(Series **)ptr));
    free(record);
}

static Record *StringListRecord_Create(ARR(RedisModuleString *) stringList) {
    StringListRecord *result =
        (StringListRecord *)MR_RecordCreate(StringListRecordType, sizeof(*result));
    result->stringList = stringList;
    return &result->base;
}

static void StringListRecord_Free(void *base) {
    StringListRecord *record = base;
    array_free_ex(record->stringList,
                  RedisModule_FreeString(rts_staticCtx, *(RedisModuleString **)ptr));
    free(record);
}
