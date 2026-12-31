/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "indexer.h"
#include "module.h"
#include "common.h"

#include "consts.h"
#include "utils/overflow.h"

#include <limits.h>
#include <stdint.h>
#include <string.h>
#include <rmutil/alloc.h>

RedisModuleDict *labelsIndex;  // maps label to it's ts keys.
RedisModuleDict *tsLabelIndex; // owns one entry per indexed series

// Forward label leaves borrow this entry, so changing the TTL costs one update per series.
typedef struct
{
    RedisModuleDict *labels;
    union
    {
        mstime_t deadline;
        RedisModuleString *name;
    };
} IndexEntry;

static bool trackExpiry;
extern bool isReshardTrimming, isAsmTrimming, isAsmImporting;

#define KV_PREFIX_LITERAL "__index_"
#define K_PREFIX_LITERAL "__key_index_"
#define KV_PREFIX KV_PREFIX_LITERAL "%s=%s"
#define K_PREFIX K_PREFIX_LITERAL "%s"

void IndexInit() {
    // Older cores allow module TTL changes without keyspace notifications.
    int (*version)(void) = NULL;
    trackExpiry = RedisModule_GetApi &&
                  RedisModule_GetApi("RedisModule_GetExpiryNotificationVersion", &version) ==
                      REDISMODULE_OK &&
                  version && version() == 1;
    labelsIndex = RedisModule_CreateDict(NULL);
    tsLabelIndex = RedisModule_CreateDict(NULL);
}

static int DefragIndexLeaf(RedisModuleDefragCtx *ctx,
                           void *data,
                           __unused unsigned char *key,
                           __unused size_t keylen,
                           void **newptr) {
    static RedisModuleString *seekTo = NULL;
    *newptr = (void *)defragDict(ctx, (RedisModuleDict *)data, NULL, &seekTo);
    return (seekTo == NULL) ? DefragStatus_Finished : DefragStatus_Paused;
}

static int DefragIndexEntry(RedisModuleDefragCtx *ctx,
                            void *data,
                            unsigned char *key,
                            size_t keylen,
                            void **newptr) {
    IndexEntry *entry = data;
    void *labels = NULL;
    int status = DefragIndexLeaf(ctx, entry->labels, key, keylen, &labels);
    entry->labels = labels;
    *newptr = entry;
    return status;
}

int DefragIndex(RedisModuleDefragCtx *ctx) {
    static RedisModuleString *seekTo = NULL;
    static RedisModuleDict **index = &labelsIndex;

    // can only defrag one index at a time
    *index = defragDict(
        ctx, *index, index == &labelsIndex ? DefragIndexLeaf : DefragIndexEntry, &seekTo);
    if (seekTo != NULL) { // defrag paused
        return DefragStatus_Paused;
    }

    index = (index == &labelsIndex) ? &tsLabelIndex : &labelsIndex;
    if (index == &labelsIndex) { // defragged both indexes, done
        return DefragStatus_Finished;
    }

    return DefragIndex(ctx);
}

void FreeLabels(void *value, size_t labelsCount) {
    Label *labels = (Label *)value;
    for (int i = 0; i < labelsCount; ++i) {
        if (labels[i].key)
            RedisModule_FreeString(NULL, labels[i].key);
        if (labels[i].value)
            RedisModule_FreeString(NULL, labels[i].value);
    }
    free(labels);
}

static int parseValueList(char *token, size_t *count, RedisModuleString ***values) {
    char *iter_ptr;

    if (token == NULL) {
        return TSDB_ERROR;
    }

    const size_t token_len = strnlen(token, PTRDIFF_MAX);

    if (token[token_len - 1] == ')') {
        token[token_len - 1] = '\0'; // remove closing parentheses
    } else {
        return TSDB_ERROR;
    }

    size_t filterCount = 0;

    for (size_t i = 0; token[i] != '\0' && i < token_len; ++i) {
        if (token[i] == ',') {
            filterCount++;
        }
    }

    if (token_len <= 1) {
        // when the token is <=1 it means that we have an empty list
        *count = 0;
        *values = NULL;
        return TSDB_OK;
    } else if (filterCount == SIZE_MAX) {
        // Returning before the overflow.
        return TSDB_ERROR;
    } else {
        *count = filterCount + 1;
    }

    if (check_mul_overflow(*count, sizeof(RedisModuleString *))) {
        return TSDB_ERROR;
    }

    *values = calloc(*count, sizeof(RedisModuleString *));

    char *subToken = strtok_r(token, ",", &iter_ptr);
    for (int i = 0; i < *count; i++) {
        if (subToken == NULL) {
            return TSDB_ERROR;
        }
        (*values)[i] = RedisModule_CreateStringPrintf(NULL, "%s", subToken);
        subToken = strtok_r(NULL, ",", &iter_ptr);
    }
    return TSDB_OK;
}

int parsePredicate(RedisModuleCtx *ctx,
                   const char *label_value_pair,
                   size_t label_value_pair_size,
                   QueryPredicate *retQuery,
                   const char *separator) {
    char *token;
    char *iter_ptr;
    char *labelstr = malloc((label_value_pair_size + 1) * sizeof(char));
    labelstr[label_value_pair_size] = '\0';
    strncpy(labelstr, label_value_pair, label_value_pair_size);

    // Extract key
    token = strtok_r(labelstr, separator, &iter_ptr);
    if (token == NULL) {
        free(labelstr);
        return TSDB_ERROR;
    }
    retQuery->key = RedisModule_CreateString(NULL, token, strlen(token));

    // Extract value
    token = strtok_r(NULL, separator, &iter_ptr);
    if (strstr(separator, "=(") != NULL) {
        if (parseValueList(token, &retQuery->valueListCount, &retQuery->valuesList) == TSDB_ERROR) {
            RedisModule_FreeString(NULL, retQuery->key);
            retQuery->key = NULL;
            free(labelstr);
            return TSDB_ERROR;
        }
    } else if (token != NULL) {
        retQuery->valueListCount = 1;
        retQuery->valuesList = malloc(sizeof(RedisModuleString *));
        retQuery->valuesList[0] = RedisModule_CreateString(NULL, token, strlen(token));
    } else {
        retQuery->valuesList = NULL;
        retQuery->valueListCount = 0;
    }
    free(labelstr);
    return TSDB_OK;
}

int CountPredicateType(QueryPredicateList *queries, PredicateType type) {
    int count = 0;
    for (int i = 0; i < queries->count; i++) {
        if (queries->list[i].type == type) {
            count++;
        }
    }
    return count;
}

static inline void labelsIndexRemoveTsKey(RedisModuleDict *leaf,
                                          RedisModuleString *key,
                                          RedisModuleString *ts_key,
                                          RedisModuleDict *_labelsIndex) {
    RedisModule_DictDel(leaf, ts_key, NULL);
    if (RedisModule_DictSize(leaf) == 0) {
        RedisModule_FreeDict(NULL, leaf);
        RedisModule_DictDel(_labelsIndex, key, NULL);
    }
}

void RefreshIndexExpiry(RedisModuleCtx *ctx, RedisModuleString *key, bool persistent) {
    if (!trackExpiry)
        return;
    IndexEntry *entry = RedisModule_DictGet(tsLabelIndex, key, NULL);
    if (!entry)
        return;
    if (persistent) {
        entry->deadline = REDISMODULE_NO_EXPIRE;
        return;
    }
    RedisModuleKey *handle =
        RedisModule_OpenKey(ctx, key, REDISMODULE_READ | REDISMODULE_OPEN_KEY_NOEFFECTS);
    entry->deadline = handle ? RedisModule_GetAbsExpire(handle) : 0;
    if (handle)
        RedisModule_CloseKey(handle);
}

static void labelIndexUnderKey(RedisModuleString *key,
                               RedisModuleString *ts_key,
                               IndexEntry *entry) {
    RedisModuleDict *leaf = RedisModule_DictGet(labelsIndex, key, NULL);
    if (!leaf) {
        leaf = RedisModule_CreateDict(NULL);
        RedisModule_DictSet(labelsIndex, key, leaf);
    }
    RedisModule_DictSet(leaf, ts_key, entry);
    RedisModule_DictSet(entry->labels, key, NULL);
}

void IndexMetric(RedisModuleString *ts_key,
                 Label *labels,
                 size_t labels_count,
                 RedisModuleKey *handle) {
    if (!labels_count)
        return;
    IndexEntry *entry = RedisModule_DictGet(tsLabelIndex, ts_key, NULL);
    if (!entry) {
        entry = malloc(sizeof(*entry));
        entry->labels = RedisModule_CreateDict(NULL);
        // Old cores must check every match. Reuse the name instead of copying it on each read.
        if (!trackExpiry)
            entry->name = RedisModule_HoldString(NULL, ts_key);
        RedisModule_DictSet(tsLabelIndex, ts_key, entry);
    }
    // COPY installs its destination after the module copy callback.
    if (trackExpiry)
        entry->deadline = handle ? RedisModule_GetAbsExpire(handle) : 0;
    const char *key_string, *value_string;
    for (int i = 0; i < labels_count; i++) {
        size_t _s;
        key_string = RedisModule_StringPtrLen(labels[i].key, &_s);
        value_string = RedisModule_StringPtrLen(labels[i].value, &_s);
        RedisModuleString *indexed_key_value =
            RedisModule_CreateStringPrintf(NULL, KV_PREFIX, key_string, value_string);
        RedisModuleString *indexed_key = RedisModule_CreateStringPrintf(NULL, K_PREFIX, key_string);

        labelIndexUnderKey(indexed_key_value, ts_key, entry);
        labelIndexUnderKey(indexed_key, ts_key, entry);

        RedisModule_FreeString(NULL, indexed_key_value);
        RedisModule_FreeString(NULL, indexed_key);
    }
}

// Removes the ts from the label index and from the inverse index, if exist.
// del_key should be false if caller wants to avoid iterator invalidation.
void RemoveIndexedMetric_generic(RedisModuleString *ts_key,
                                 RedisModuleDict *_labelsIndex,
                                 RedisModuleDict *_tsLabelIndex,
                                 bool del_key) {
    int nokey = 0;
    IndexEntry *entry = RedisModule_DictGet(_tsLabelIndex, ts_key, &nokey);
    if (nokey) { // series has no labels or already been removed from index
        return;
    }

    RedisModuleDict *ts_leaf = entry->labels;
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(ts_leaf, "^", NULL, 0);
    RedisModuleString *currentLabelKey;
    while ((currentLabelKey = RedisModule_DictNext(NULL, iter, NULL)) != NULL) {
        RedisModuleDict *leaf = RedisModule_DictGet(_labelsIndex, currentLabelKey, NULL);
        if (leaf)
            labelsIndexRemoveTsKey(leaf, currentLabelKey, ts_key, _labelsIndex);
        RedisModule_FreeString(NULL, currentLabelKey);
    }
    RedisModule_DictIteratorStop(iter);
    RedisModule_FreeDict(NULL, ts_leaf);
    if (!trackExpiry)
        RedisModule_FreeString(NULL, entry->name);
    free(entry);
    if (del_key) {
        RedisModule_DictDel(_tsLabelIndex, ts_key, NULL);
    }
}

// Removes the ts from the label index and from the inverse index, if exist.
void RemoveIndexedMetric(RedisModuleString *ts_key) {
    RemoveIndexedMetric_generic(ts_key, labelsIndex, tsLabelIndex, true);
}

// Removes all indexed metrics
void RemoveAllIndexedMetrics_generic(RedisModuleDict *_labelsIndex,
                                     RedisModuleDict **_tsLabelIndex) {
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(*_tsLabelIndex, "^", NULL, 0);
    RedisModuleString *currentTSKey;
    while ((currentTSKey = RedisModule_DictNext(NULL, iter, NULL)) != NULL) {
        RemoveIndexedMetric_generic(currentTSKey, _labelsIndex, *_tsLabelIndex, false);
        RedisModule_FreeString(NULL, currentTSKey);
    }
    RedisModule_DictIteratorStop(iter);
    RedisModule_FreeDict(NULL, *_tsLabelIndex);
    *_tsLabelIndex = RedisModule_CreateDict(NULL);
}

void RemoveAllIndexedMetrics() {
    RemoveAllIndexedMetrics_generic(labelsIndex, &tsLabelIndex);
}

int IsKeyIndexed(RedisModuleString *ts_key) {
    int nokey;
    RedisModule_DictGet(tsLabelIndex, ts_key, &nokey);
    return !nokey;
}

// Estimates the label-index memory attributable to a single time series (MOD-6409 #6).
//
// The index is global module state rather than part of the value object, but the
// ticket lists it as a memUsage() fix, so it is summed into SeriesMemUsage() and thus
// reported by both TS.INFO and MEMORY USAGE. Apportioning the shared leaves by 1/N
// keeps the property that summing over all keys counts the index exactly once.
//
// Two contributions are summed:
//   1. The inverse-index dict (tsLabelIndex[ts_key]), which is owned exclusively by
//      this key, is counted in full.
//   2. Each shared leaf dict in labelsIndex (one per "label=value" / "label" the key
//      indexes) is shared by every key carrying that same label, so only this key's
//      per-entry slice (size / entry-count) is attributed to it.
//
// Dict sizes come from RedisModule_MallocSizeDict(), which is itself an approximation,
// so the result is an estimate.
//
// Note: the per-key number is not static — it shifts as other keys with the same
// label are added or removed, because entries (the denominator) changes. This is
// intentional: the 1/N slice keeps the sum-over-all-keys invariant correct, which
// is what matters for capacity estimates. Individual MEMORY USAGE calls on a live
// system will show small fluctuations as the keyspace changes.
size_t IndexMemUsage(RedisModuleString *ts_key) {
    if (ts_key == NULL) {
        return 0;
    }
    int nokey = 0;
    IndexEntry *entry = RedisModule_DictGet(tsLabelIndex, ts_key, &nokey);
    if (nokey) { // series has no labels or is not indexed
        return 0;
    }

    RedisModuleDict *ts_leaf = entry->labels;
    size_t total = RedisModule_MallocSize(entry) + RedisModule_MallocSizeDict(ts_leaf);

    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(ts_leaf, "^", NULL, 0);
    RedisModuleString *labelKey;
    while ((labelKey = RedisModule_DictNext(NULL, iter, NULL)) != NULL) {
        int leaf_nokey = 0;
        RedisModuleDict *leaf = RedisModule_DictGet(labelsIndex, labelKey, &leaf_nokey);
        if (!leaf_nokey && leaf != NULL) {
            const uint64_t entries = RedisModule_DictSize(leaf);
            if (entries > 0) {
                total += RedisModule_MallocSizeDict(leaf) / entries;
            }
        }
        RedisModule_FreeString(NULL, labelKey);
    }
    RedisModule_DictIteratorStop(iter);

    return total;
}

static uint64_t _calc_dicts_total_size(RedisModuleDict **dicts, size_t dict_size) {
    uint64_t total_size = 0;
    for (size_t i = 0; i < dict_size; i++) {
        if (dicts[i] != NULL) {
            total_size += RedisModule_DictSize(dicts[i]);
        }
    }

    return total_size;
}

void GetPredicateKeysDicts(RedisModuleCtx *ctx,
                           const QueryPredicate *predicate,
                           RedisModuleDict ***dicts,
                           size_t *dicts_size) {
    /*
     * Return the dictionary of all the keys that match the predicate.
     */
    RedisModuleString *index_key;
    size_t _s;
    const char *key = RedisModule_StringPtrLen(predicate->key, &_s);
    const char *value;

    if (predicate->type == NCONTAINS || predicate->type == CONTAINS) {
        *dicts = (RedisModuleDict **)malloc(sizeof(RedisModuleDict *));
        *dicts_size = 1;
        index_key = RedisModule_CreateStringPrintf(
            ctx, K_PREFIX, RedisModule_StringPtrLen(predicate->key, &_s));
        (*dicts)[0] = RedisModule_DictGet(labelsIndex, index_key, NULL);
        RedisModule_FreeString(ctx, index_key);

        return;
    }

    size_t to_allocate = 0;

    if (__builtin_mul_overflow(
            predicate->valueListCount, sizeof(RedisModuleDict *), &to_allocate)) {
        return;
    }

    // one or more entries
    *dicts = (RedisModuleDict **)malloc(to_allocate);
    *dicts_size = predicate->valueListCount;

    for (size_t i = 0; i < predicate->valueListCount; ++i) {
        value = RedisModule_StringPtrLen(predicate->valuesList[i], &_s);
        index_key = RedisModule_CreateStringPrintf(ctx, KV_PREFIX, key, value);
        (*dicts)[i] = RedisModule_DictGet(labelsIndex, index_key, NULL);
        RedisModule_FreeString(ctx, index_key);
    }
}

void PromoteSmallestPredicateToFront(RedisModuleCtx *ctx,
                                     QueryPredicate *index_predicate,
                                     size_t predicate_count) {
    /*
     * Find the predicate that has the minimal amount of keys that match to it, and move it to the
     * beginning of the predicate list so we will start our calculation from the smallest predicate.
     * This is an optimization, so we will copy the smallest dict possible.
     */
    if (predicate_count <= 1) {
        return;
    }

    int minIndex = 0;
    uint64_t minSize = UINT64_MAX;
    bool isCloned;
    uint64_t currentDictSize;
    RedisModuleDict **dicts = NULL;
    size_t dicts_size;
    for (size_t i = 0; i < predicate_count; ++i) {
        if (!IS_INCLUSION(index_predicate[i].type)) {
            // There is at least 1 inclusion predicate
            continue;
        }

        dicts_size = 0;
        GetPredicateKeysDicts(ctx, &index_predicate[i], &dicts, &dicts_size);
        uint64_t curSize = _calc_dicts_total_size(dicts, dicts_size);
        free(dicts);
        if (curSize < minSize) {
            minIndex = i;
            minSize = curSize;
        }
    }

    // switch between the minimal predicate and the predicate in the first place
    if (minIndex != 0) {
        __SWAP(index_predicate[minIndex], index_predicate[0]);
    }
}

static bool _isKeySatisfyAllPredicates(RedisModuleCtx *ctx,
                                       const char *currentKey,
                                       size_t currentKeyLen,
                                       const QueryPredicate *index_predicate,
                                       size_t predicate_count) {
    RedisModuleDict **dicts = NULL;
    size_t dicts_size;
    for (size_t i = 1; i < min(predicate_count, SIZE_MAX - 1); ++i) {
        bool inclusion = IS_INCLUSION(index_predicate[i].type);
        GetPredicateKeysDicts(ctx, &index_predicate[i], &dicts, &dicts_size);
        bool found = false;
        for (size_t j = 0; j < dicts_size; j++) {
            RedisModuleDict *curDict = dicts[j];
            if (!curDict) { // empty dict
                continue;
            }

            int doesNotExist = 0;
            RedisModule_DictGetC(curDict, (char *)currentKey, currentKeyLen, &doesNotExist);
            if (!doesNotExist) {
                found = true;
            }
        }
        free(dicts);

        if ((inclusion && !found) || (!inclusion && found)) {
            return false;
        }
    }

    return true;
}

static inline bool OwnKeyDuringSharding(
    RedisModuleString *key) { // RE version; during non-ASM reshards
    int slot = RedisModule_ShardingGetKeySlot(key);
    if (slot < 0) // sharding config not set
        return false;
    int firstSlot, lastSlot;
    RedisModule_ShardingGetSlotRange(&firstSlot, &lastSlot);
    return firstSlot <= slot && slot <= lastSlot;
}

static inline bool OwnKeyDuringASM(RedisModuleString *key) { // ASM version
    unsigned int slot = RedisModule_ClusterKeySlot(key);
    return RedisModule_ClusterCanAccessKeysInSlot(slot);
}

// Results here come from our in-memory label index, not the Redis keyspace, so core's
// per-slot ownership filtering never applies to them. The index is cleaned lazily (via
// unlink/keyspace notifications), so during a slot migration it still contains keys for
// slots this shard no longer owns (reshard/ASM trim) or does not own yet (ASM import).
// Drop those so we don't report series that aren't this shard's responsibility.
static void TrimUnownedKeysDuringReshard(RedisModuleDict *res) {
    if (likely(!(isReshardTrimming || isAsmTrimming || isAsmImporting))) {
        return;
    }
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(res, "^", NULL, 0);
    RedisModuleString *currentKey;
    while ((currentKey = RedisModule_DictNext(NULL, iter, NULL)) != NULL) {
        bool ownCurrentKey =
            (isReshardTrimming ? OwnKeyDuringSharding : OwnKeyDuringASM)(currentKey);
        if (!ownCurrentKey) {
            RedisModule_DictDel(res, currentKey, NULL);
            RedisModule_DictIteratorReseek(iter, ">", currentKey);
        }
        RedisModule_FreeString(NULL, currentKey);
    }
    RedisModule_DictIteratorStop(iter);
}

// Redis decides visibility for due or unknown deadlines, including frozen script time.
// NOEFFECTS prevents lazy expiration from modifying the index while it is being scanned.
static inline bool visible(RedisModuleCtx *ctx,
                           IndexEntry *entry,
                           mstime_t now,
                           char *key,
                           size_t len) {
    if (trackExpiry && (entry->deadline == REDISMODULE_NO_EXPIRE || entry->deadline > now))
        return true;
    RedisModuleString *name = trackExpiry ? RedisModule_CreateString(NULL, key, len) : entry->name;
    RedisModuleKey *handle =
        RedisModule_OpenKey(ctx, name, REDISMODULE_READ | REDISMODULE_OPEN_KEY_NOEFFECTS);
    bool exists = handle != NULL;
    if (handle)
        RedisModule_CloseKey(handle);
    if (trackExpiry)
        RedisModule_FreeString(NULL, name);
    return exists;
}

static RedisModuleDict *queryIndex(RedisModuleCtx *ctx,
                                   QueryPredicate *index_predicate,
                                   size_t predicate_count,
                                   bool *hasPermissionError,
                                   bool checkExpiry) {
    mstime_t now = checkExpiry && trackExpiry ? RedisModule_Milliseconds() : 0;
    RedisModuleDict *res = RedisModule_CreateDict(ctx);
    if (predicate_count == 0) {
        return res;
    }

    PromoteSmallestPredicateToFront(ctx, index_predicate, predicate_count);

    QueryPredicate *predicate = &index_predicate[0];

    if (!IS_INCLUSION(predicate->type)) {
        return res;
    }

    RedisModuleDict **dicts = NULL;
    size_t dicts_size = 0;
    GetPredicateKeysDicts(ctx, &index_predicate[0], &dicts, &dicts_size);

    // Resolve the user once for the whole multi-dict scan so ACL checks
    // below don't alloc/free a RedisModuleUser per candidate key.
    User_Ctx_t userCtx = { .user = NULL, .is_owned = false };
    if (hasPermissionError) {
        userCtx = GetUserFromContext(ctx);
    }

    for (size_t i = 0; i < dicts_size; i++) {
        RedisModuleDict *dict = dicts[i];
        if (dict == NULL) {
            continue;
        }

        RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(dict, "^", NULL, 0);
        char *currentKey = NULL;
        size_t currentKeyLen = 0;
        void *data;
        while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, &data)) != NULL) {
            if (hasPermissionError) {
                if (!CheckKeyIsAllowedToReadC(ctx, userCtx.user, currentKey, currentKeyLen)) {
                    *hasPermissionError = true;
                    continue;
                }
            }
            if (_isKeySatisfyAllPredicates(
                    ctx, currentKey, currentKeyLen, index_predicate, predicate_count) &&
                (!checkExpiry || visible(ctx, data, now, currentKey, currentKeyLen))) {
                RedisModule_DictSetC(res, currentKey, currentKeyLen, (void *)1);
            }
        }
        RedisModule_DictIteratorStop(iter);
    }

    FreeUser(&userCtx);
    free(dicts);

    TrimUnownedKeysDuringReshard(res);

    return res;
}

// Multi-read commands already open each matching key.
RedisModuleDict *QueryIndex(RedisModuleCtx *ctx,
                            QueryPredicate *predicates,
                            size_t count,
                            bool *permissionError) {
    return queryIndex(ctx, predicates, count, permissionError, false);
}

RedisModuleDict *QueryVisibleIndex(RedisModuleCtx *ctx, QueryPredicate *predicates, size_t count) {
    return queryIndex(ctx, predicates, count, NULL, true);
}

RedisModuleDict *GetAllIndexedSeriesKeys(RedisModuleCtx *ctx) {
    mstime_t now = trackExpiry ? RedisModule_Milliseconds() : 0;
    RedisModuleDict *res = RedisModule_CreateDict(ctx);
    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(tsLabelIndex, "^", NULL, 0);
    char *currentKey;
    size_t currentKeyLen;
    void *data;
    while ((currentKey = RedisModule_DictNextC(iter, &currentKeyLen, &data)) != NULL) {
        if (visible(ctx, data, now, currentKey, currentKeyLen))
            RedisModule_DictSetC(res, currentKey, currentKeyLen, (void *)1);
    }
    RedisModule_DictIteratorStop(iter);

    TrimUnownedKeysDuringReshard(res);

    return res;
}

RedisModuleString *QueryLabelsBuildPrefix(QueryLabelsSubtype subtype,
                                          RedisModuleString *labelFilter) {
    return subtype == QueryLabelsSubtype_Labels
               ? RedisModule_CreateStringPrintf(NULL, K_PREFIX, "")
               : RedisModule_CreateStringPrintf(
                     NULL, KV_PREFIX, RedisModule_StringPtrLen(labelFilter, NULL), "");
}

// Label keys can no longer contain '=' (parseLabelsFromArgs rejects it at creation), but
// series indexed before that existed. For such a series, a KV entry's "key=value" content
// is ambiguous: e.g. key "a=b" value "c" and key "a" value "b=c" both flatten differently,
// but a VALUES(a) lookup can't tell "a=b=c" (real key "a=b") from a genuine key "a" without
// cross-checking. A real key always has an exact "__key_index_"-prefixed leaf entry, so if
// some OTHER real key strictly longer than candidateLabel is itself a "key=" prefix of this
// entry's content, the content truly belongs to that longer key, not to candidateLabel.
static bool ValuesMatchShadowedByLongerKey(RedisModuleDict *leaf,
                                           const char *content,
                                           size_t contentLen,
                                           size_t candidateLabelLen) {
    size_t kLitLen = strlen(K_PREFIX_LITERAL);
    bool shadowed = false;
    RedisModuleDictIter *kiter = RedisModule_DictIteratorStartC(leaf, "^", NULL, 0);
    char *kEntryBuf;
    size_t kEntryLen;
    while (!shadowed && (kEntryBuf = RedisModule_DictNextC(kiter, &kEntryLen, NULL)) != NULL) {
        if (kEntryLen <= kLitLen || memcmp(kEntryBuf, K_PREFIX_LITERAL, kLitLen) != 0) {
            continue;
        }
        const char *otherKey = kEntryBuf + kLitLen;
        size_t otherKeyLen = kEntryLen - kLitLen;
        if (otherKeyLen > candidateLabelLen && otherKeyLen < contentLen &&
            memcmp(content, otherKey, otherKeyLen) == 0 && content[otherKeyLen] == '=') {
            shadowed = true;
        }
    }
    RedisModule_DictIteratorStop(kiter);
    return shadowed;
}

void QueryLabelsFromIndex(const char *tsKey,
                          size_t tsKeyLen,
                          QueryLabelsSubtype subtype,
                          const char *prefixBuf,
                          size_t prefixLen,
                          void (*emit)(void *userData, const char *buf, size_t len),
                          void *userData) {
    int nokey = 0;
    IndexEntry *entry = RedisModule_DictGetC(tsLabelIndex, (void *)tsKey, tsKeyLen, &nokey);
    if (nokey) {
        return;
    }

    RedisModuleDict *leaf = entry->labels;
    size_t kvLitLen = strlen(KV_PREFIX_LITERAL);
    size_t candidateLabelLen = subtype == QueryLabelsSubtype_Values ? prefixLen - kvLitLen - 1 : 0;

    RedisModuleDictIter *iter = RedisModule_DictIteratorStartC(leaf, "^", NULL, 0);
    char *entryBuf;
    size_t entryLen;
    while ((entryBuf = RedisModule_DictNextC(iter, &entryLen, NULL)) != NULL) {
        if (entryLen < prefixLen || memcmp(entryBuf, prefixBuf, prefixLen) != 0) {
            continue;
        }
        if (subtype == QueryLabelsSubtype_Values &&
            ValuesMatchShadowedByLongerKey(
                leaf, entryBuf + kvLitLen, entryLen - kvLitLen, candidateLabelLen)) {
            continue;
        }
        emit(userData, entryBuf + prefixLen, entryLen - prefixLen);
        if (subtype == QueryLabelsSubtype_Values) {
            break; // a series has at most one value for a given label name
        }
    }
    RedisModule_DictIteratorStop(iter);
}

void QueryPredicate_Free(QueryPredicate *predicate_list, size_t count) {
    for (size_t predicate_index = 0; predicate_index < count; predicate_index++) {
        QueryPredicate *predicate = &predicate_list[predicate_index];
        if (predicate->valuesList != NULL) {
            for (size_t i = 0; i < predicate->valueListCount; i++) {
                if (predicate->valuesList[i] != NULL) {
                    RedisModule_FreeString(NULL, predicate->valuesList[i]);
                }
            }
        }
        free(predicate->key);
        free(predicate->valuesList);
    }
}

void QueryPredicateList_Free(QueryPredicateList *list) {
    // Atomic: LibMR duplicates/frees the QueryPredicates_Arg/QueryLabelsArg holding this list
    // from its own execution threads (QueryPredicates_Duplicate/ObjectFree, QueryLabelsArg_*),
    // concurrently with whichever thread drops this module's own reference. Every touch of
    // `ref` - increments in libmr_commands.c included - has to be atomic for the count spread
    // across those threads to stay consistent.
    if (__atomic_sub_fetch(&list->ref, 1, __ATOMIC_RELAXED) > 0) {
        return;
    }

    for (size_t i = 0; i < list->count; i++) {
        QueryPredicate_Free(&list->list[i], 1);
    }

    free(list->list);
    free(list);
}
