/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#ifndef REDISTIMESERIES_LIBMR_RESULT_VALIDATION_H
#define REDISTIMESERIES_LIBMR_RESULT_VALIDATION_H

#include "libmr_integration.h"

// Validate one shard without emitting a reply. The caller reports one error.
static inline bool valid_gears_record(Record *record,
                                      const MRRecordType *containerType,
                                      const MRRecordType *elementType) {
    if (!record || record->recordType != containerType)
        return false;
    const bool isMap = containerType == GetMapRecordType();
    const size_t count =
        isMap ? MapRecord_GetLen((MapRecord *)record) : ListRecord_GetLen((ListRecord *)record);
    if (isMap && count % 2 != 0)
        return false;
    for (size_t j = 0; j < count; j++) {
        const Record *child = isMap ? MapRecord_GetRecord((MapRecord *)record, j)
                                    : ListRecord_GetRecord((ListRecord *)record, j);
        const MRRecordType *expected = isMap && j % 2 == 0 ? GetStringRecordType() : elementType;
        if (!child || child->recordType != expected)
            return false;
    }
    return true;
}

// Validate every shard before emitting any reply. A malformed later shard must
// fail the whole query rather than return a partial result or an invalid RESP reply.
static inline bool validate_gears_results(ExecutionCtx *eCtx,
                                          RedisModuleCtx *ctx,
                                          const MRRecordType *containerType,
                                          const MRRecordType *elementType) {
    const size_t len = MR_ExecutionCtxGetResultsLen(eCtx);
    for (size_t i = 0; i < len; i++) {
        if (!valid_gears_record(MR_ExecutionCtxGetResult(eCtx, i), containerType, elementType)) {
            RedisModule_Log(ctx, "warning", "Unexpected shard result type in multi-key command");
            RedisModule_ReplyWithError(ctx,
                                       "ERR Unexpected shard result type in multi-key command");
            return false;
        }
    }
    return true;
}

#endif
