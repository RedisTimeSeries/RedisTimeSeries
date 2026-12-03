/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
/* Exercise the real command completion callback with injected LibMR results.
 * This separate executable keeps command implementations out of the main unit binary.
 */
#define REDISMODULE_MAIN
#define MR_ExecutionCtxGetResultsLen completion_result_count
#define MR_ExecutionCtxGetResult completion_result
#define MR_ExecutionCtxGetErrorsLen completion_error_count
#define RTS_UnblockClient completion_unblock
#define GetListRecordType completion_list_type
#define GetMapRecordType completion_map_type
#define GetStringRecordType completion_string_type
#include "../../src/libmr_commands.c"

static MRRecordType list_type, map_type, string_type;
static Record *shards[2];
static int errors, headers, values, unblocks, resp3;
static const char *last_error;

MRRecordType *completion_list_type(void) {
    return &list_type;
}
MRRecordType *completion_map_type(void) {
    return &map_type;
}
MRRecordType *completion_string_type(void) {
    return &string_type;
}
size_t completion_result_count(ExecutionCtx *ctx) {
    return 2;
}
size_t completion_error_count(ExecutionCtx *ctx) {
    return 0;
}
Record *completion_result(ExecutionCtx *ctx, size_t i) {
    return shards[i];
}
static RedisModuleCtx *completion_context(RedisModuleBlockedClient *bc) {
    return (RedisModuleCtx *)shards;
}
void completion_unblock(RedisModuleBlockedClient *bc, void *ctx) {
    unblocks++;
}
static int completion_flags(RedisModuleCtx *ctx) {
    return resp3 ? REDISMODULE_CTX_FLAGS_RESP3 : 0;
}
static int completion_header(RedisModuleCtx *ctx, long len) {
    headers++;
    return REDISMODULE_OK;
}
static int completion_reply_error(RedisModuleCtx *ctx, const char *error) {
    errors++;
    last_error = error;
    return REDISMODULE_OK;
}
static void completion_log(RedisModuleCtx *ctx, const char *level, const char *format, ...) {}
static void completion_value(RedisModuleCtx *ctx, void *record) {
    values++;
}

static int run_case(int protocol, int malformed) {
    resp3 = protocol == 3;
    errors = headers = values = unblocks = 0;
    last_error = NULL;
    Record value = { .recordType = &list_type };
    Record key = { .recordType = &string_type };
    ListRecord first = { .base.recordType = resp3 ? &map_type : &list_type,
                         .records = array_new(Record *, 2) };
    if (resp3)
        first.records = array_append(first.records, &key);
    first.records = array_append(first.records, &value);
    ListRecord second = { .base.recordType = resp3 ? &map_type : &list_type,
                          .records = array_new(Record *, 2) };
    if (resp3)
        second.records = array_append(second.records, &key);
    second.records = array_append(second.records, malformed == 2 ? &key : &value);
    if (malformed == 1)
        second.base.recordType = &string_type;
    shards[0] = (Record *)&first;
    shards[1] = (Record *)&second;

    // Invoke the dispatcher registered by TSDB_mget_MR, including protocol
    // selection and client unblocking, not validate_gears_results directly.
    mget_done((ExecutionCtx *)shards, (void *)shards);
    int ok = unblocks == 1;
    if (malformed) {
        ok = ok && errors == 1 && headers == 0 && values == 0 && last_error &&
             strstr(last_error, "Unexpected shard result type");
    } else {
        ok = ok && errors == 0 && headers == 1 && values == (resp3 ? 4 : 2);
    }
    printf("RESP%d %s: errors=%d headers=%d values=%d unblocks=%d %s\n",
           protocol,
           malformed == 1   ? "bad second container"
           : malformed == 2 ? "bad second child"
                            : "valid control",
           errors,
           headers,
           values,
           unblocks,
           ok ? "PASS" : "FAIL");
    array_free(first.records);
    array_free(second.records);
    return !ok;
}

int main(void) {
    RMUTil_InitAlloc();
    TSGlobalConfig.libmrProtocol = LIBMR_PROTOCOL_GEARS;
    RedisModule_GetThreadSafeContext = completion_context;
    RedisModule_GetContextFlags = completion_flags;
    RedisModule_ReplyWithArray = completion_header;
    RedisModule_ReplyWithMap = completion_header;
    RedisModule_ReplyWithError = completion_reply_error;
    RedisModule_Log = completion_log;
    list_type.sendReply = completion_value;
    string_type.sendReply = completion_value;
    int failures = 0;
    for (int protocol = 2; protocol <= 3; protocol++) {
        for (int malformed = 0; malformed <= 2; malformed++)
            failures += run_case(protocol, malformed);
    }
    return failures != 0;
}
