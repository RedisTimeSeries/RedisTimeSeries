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

static MRRecordType list_type;
static MRRecordType map_type;
static MRRecordType string_type;
static Record *shards[2];
static int errors;
static int headers;
static int values;
static int unblocks;
static int resp3;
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
    (void)ctx;

    return 2;
}
size_t completion_error_count(ExecutionCtx *ctx) {
    (void)ctx;

    return 0;
}
Record *completion_result(ExecutionCtx *ctx, size_t i) {
    (void)ctx;

    return shards[i];
}
static RedisModuleCtx *completion_context(RedisModuleBlockedClient *bc) {
    (void)bc;

    return (RedisModuleCtx *)shards;
}
void completion_unblock(RedisModuleBlockedClient *bc, void *ctx) {
    (void)bc;
    (void)ctx;

    unblocks++;
}
static int completion_flags(RedisModuleCtx *ctx) {
    (void)ctx;

    return resp3 ? REDISMODULE_CTX_FLAGS_RESP3 : 0;
}
static int completion_header(RedisModuleCtx *ctx, long len) {
    (void)ctx;
    (void)len;

    headers++;
    return REDISMODULE_OK;
}

/* The completion test is linked against the module for shared helpers. Override
 * this helper so the happy path uses the reply stubs in this test executable.
 */
void ReplyWithMapOrArray(RedisModuleCtx *ctx, long len, bool divide_by_two) {
    if (_ReplyMap(ctx))
        RedisModule_ReplyWithMap(ctx, divide_by_two ? len / 2 : len);
    else
        RedisModule_ReplyWithArray(ctx, len);
}
static int completion_reply_error(RedisModuleCtx *ctx, const char *error) {
    (void)ctx;

    errors++;
    last_error = error;
    return REDISMODULE_OK;
}
static void completion_log(
    RedisModuleCtx *ctx,
    const char *level,
    const char *format,
    ...) { // NOSONAR: RedisModule_Log callback requires a variadic signature.
    // Logging is intentionally ignored; assertions inspect the error reply.
    (void)ctx;
    (void)level;
    (void)format;
}
static void completion_value(RedisModuleCtx *ctx, void *record) {
    (void)ctx;
    (void)record;

    values++;
}

static int run_case(int protocol, int malformed) {
    resp3 = protocol == 3;
    errors = 0;
    headers = 0;
    values = 0;
    unblocks = 0;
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
    const char *case_name = "valid control";
    if (malformed == 1)
        case_name = "bad second container";
    else if (malformed == 2)
        case_name = "bad second child";
    printf("RESP%d %s: errors=%d headers=%d values=%d unblocks=%d %s\n",
           protocol,
           case_name,
           errors,
           headers,
           values,
           unblocks,
           ok ? "PASS" : "FAIL");
    array_free(first.records);
    array_free(second.records);
    return !ok;
}

// Exercise the three remaining preflight exits through their real dispatchers.
// An empty valid shard followed by malformed data must not emit even a header.
static int run_rejected_callback(int protocol, int command, int malformed) {
    resp3 = protocol == 3;
    errors = 0;
    headers = 0;
    values = 0;
    unblocks = 0;
    last_error = NULL;
    Record wrong = { .recordType = &map_type };
    ListRecord first = { .base.recordType = &list_type, .records = array_new(Record *, 0) };
    ListRecord second = { .base.recordType = &list_type, .records = array_new(Record *, 1) };
    second.records = array_append(second.records, &wrong);
    if (malformed == 1)
        second.base.recordType = &map_type;
    shards[0] = (Record *)&first;
    shards[1] = (Record *)&second;
    const char *command_name;
    if (command == 0) {
        command_name = "MRANGE";
        MRangeData *data = calloc(1, sizeof(*data));
        data->bc = (void *)shards;
        data->args.queryPredicates = calloc(1, sizeof(QueryPredicateList));
        data->args.queryPredicates->ref = 1;
        mrange_done((ExecutionCtx *)shards, data);
    } else if (command == 1) {
        command_name = "QUERYINDEX";
        queryindex_done((ExecutionCtx *)shards, shards);
    } else {
        command_name = "QUERYLABELS";
        querylabels_done((ExecutionCtx *)shards, shards);
    }
    const bool ok = errors == 1 && headers == 0 && values == 0 && unblocks == 1 && last_error &&
                    strstr(last_error, "Unexpected shard result type");
    printf("RESP%d %s malformed=%d: errors=%d headers=%d values=%d unblocks=%d %s\n",
           protocol,
           command_name,
           malformed,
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
    RedisModule_ReplyWithSet = completion_header;
    RedisModule_ReplyWithError = completion_reply_error;
    RedisModule_Log = completion_log;
    list_type.sendReply = completion_value;
    string_type.sendReply = completion_value;
    int failures = 0;
    for (int protocol = 2; protocol <= 3; protocol++) {
        for (int malformed = 0; malformed <= 2; malformed++)
            failures += run_case(protocol, malformed);
        for (int command = 0; command < 3; command++) {
            for (int malformed = 1; malformed <= 2; malformed++)
                failures += run_rejected_callback(protocol, command, malformed);
        }
    }
    return failures != 0;
}
