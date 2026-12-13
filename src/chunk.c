/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "chunk.h"
#include "common.h"
#include "enriched_chunk.h"

#include "libmr_integration.h"

#include "rmutil/alloc.h"

Chunk_t *Uncompressed_NewChunk(size_t size) {
    Chunk *newChunk = (Chunk *)malloc(sizeof(Chunk));
    newChunk->base_timestamp = 0;
    newChunk->num_samples = 0;
    newChunk->size = size;
    newChunk->samples = (Sample *)malloc(size);
#ifdef DEBUG
    memset(newChunk->samples, 0, size);
#endif

    return newChunk;
}

void Uncompressed_FreeChunk(Chunk_t *chunk) {
    if (((Chunk *)chunk)->samples) {
        free(((Chunk *)chunk)->samples);
    }
    free(chunk);
}

/**
 * TODO: describe me
 * @param chunk
 * @return
 */
Chunk_t *Uncompressed_SplitChunk(Chunk_t *chunk) {
    Chunk *curChunk = (Chunk *)chunk;
    size_t split = curChunk->num_samples / 2;
    size_t curNumSamples = curChunk->num_samples - split;

    // create chunk and copy samples
    Chunk *newChunk = Uncompressed_NewChunk(split * SAMPLE_SIZE);
    for (size_t i = 0; i < split; ++i) {
        Sample *sample = &curChunk->samples[curNumSamples + i];
        Uncompressed_AddSample(newChunk, sample);
    }

    // update current chunk
    curChunk->num_samples = curNumSamples;
    curChunk->size = curNumSamples * SAMPLE_SIZE;
    curChunk->samples = realloc(curChunk->samples, curChunk->size);

    return newChunk;
}

/**
 * Deep copy of src chunk to dst
 * @param src: src chunk
 * @return the copied chunk
 */
Chunk_t *Uncompressed_CloneChunk(const Chunk_t *src) {
    const Chunk *_src = src;
    Chunk *dst = (Chunk *)malloc(sizeof(Chunk));
    memcpy(dst, _src, sizeof(Chunk));
    dst->samples = (Sample *)malloc(dst->size);
    memcpy(dst->samples, _src->samples, dst->size);
    return dst;
}

int Uncompressed_DefragChunk(RedisModuleDefragCtx *ctx,
                             void *data,
                             __unused unsigned char *key,
                             __unused size_t keylen,
                             void **newptr) {
    Chunk *chunk = (Chunk *)data;
    chunk = defragPtr(ctx, chunk);
    chunk->samples = defragPtr(ctx, chunk->samples);
    *newptr = (void *)chunk;
    return DefragStatus_Finished;
}

static int IsChunkFull(Chunk *chunk) {
    return chunk->num_samples == chunk->size / SAMPLE_SIZE;
}

uint64_t Uncompressed_NumOfSample(Chunk_t *chunk) {
    return ((Chunk *)chunk)->num_samples;
}

static Sample *ChunkGetSample(Chunk *chunk, int index) {
    return &chunk->samples[index];
}

timestamp_t Uncompressed_GetLastTimestamp(Chunk_t *chunk) {
    if (unlikely(((Chunk *)chunk)->num_samples == 0)) { // empty chunks are being removed
        RedisModule_Log(mr_staticCtx,
                        REDISMODULE_LOGLEVEL_WARNING,
                        "Trying to get the last timestamp of empty chunk");
        return 0;
    }
    return ChunkGetSample(chunk, ((Chunk *)chunk)->num_samples - 1)->timestamp;
}

double Uncompressed_GetLastValue(Chunk_t *chunk) {
    if (unlikely(((Chunk *)chunk)->num_samples == 0)) { // empty chunks are being removed
        RedisModule_Log(mr_staticCtx,
                        REDISMODULE_LOGLEVEL_WARNING,
                        "Trying to get the last value of empty chunk");
        return 0;
    }
    return ChunkGetSample(chunk, ((Chunk *)chunk)->num_samples - 1)->value;
}

timestamp_t Uncompressed_GetFirstTimestamp(Chunk_t *chunk) {
    if (((Chunk *)chunk)->num_samples == 0) {
        // When the chunk is empty it first TS is used for the chunk dict key
        // Only the first chunk can be empty since we delete empty chunks
        return 0;
    }
    return ChunkGetSample(chunk, 0)->timestamp;
}

ChunkResult Uncompressed_AddSample(Chunk_t *chunk, Sample *sample) {
    Chunk *regChunk = (Chunk *)chunk;
    if (IsChunkFull(regChunk)) {
        return CR_END;
    }

    if (Uncompressed_NumOfSample(regChunk) == 0) {
        // initialize base_timestamp
        regChunk->base_timestamp = sample->timestamp;
    }

    regChunk->samples[regChunk->num_samples] = *sample;
    regChunk->num_samples++;

    return CR_OK;
}

/**
 * TODO: describe me
 * @param chunk
 * @param idx
 * @param sample
 */
static void upsertChunk(Chunk *chunk, size_t idx, Sample *sample) {
    if (chunk->num_samples == chunk->size / SAMPLE_SIZE) {
        chunk->size += sizeof(Sample);
        chunk->samples = realloc(chunk->samples, chunk->size);
    }
    if (idx < chunk->num_samples) { // sample is not last
        memmove(&chunk->samples[idx + 1],
                &chunk->samples[idx],
                (chunk->num_samples - idx) * sizeof(Sample));
    }
    chunk->samples[idx] = *sample;
    chunk->num_samples++;
}

/**
 * TODO: describe me
 * @param uCtx
 * @param size
 * @return
 */
ChunkResult Uncompressed_UpsertSample(UpsertCtx *uCtx, int *size, DuplicatePolicy duplicatePolicy) {
    *size = 0;
    Chunk *regChunk = (Chunk *)uCtx->inChunk;
    timestamp_t ts = uCtx->sample.timestamp;
    const unsigned int numSamples = regChunk->num_samples;
    // find sample location
    size_t i = 0;
    Sample *sample = NULL;
    for (; i < numSamples; ++i) {
        sample = ChunkGetSample(regChunk, i);
        if (ts <= sample->timestamp) {
            break;
        }
    }
    // update value in case timestamp exists
    if (sample != NULL && ts == sample->timestamp) {
        ChunkResult cr = handleDuplicateSample(duplicatePolicy, *sample, &uCtx->sample);
        if (cr != CR_OK) {
            return CR_ERR;
        }
        regChunk->samples[i].value = uCtx->sample.value;
        return CR_OK;
    }

    if (i == 0) {
        regChunk->base_timestamp = ts;
    }

    upsertChunk(regChunk, i, &uCtx->sample);
    *size = 1;
    return CR_OK;
}

size_t Uncompressed_DelRange(Chunk_t *chunk, timestamp_t startTs, timestamp_t endTs) {
    Chunk *regChunk = (Chunk *)chunk;
    Sample *newSamples = (Sample *)malloc(regChunk->size);
    size_t i = 0;
    size_t new_count = 0;
    for (; i < regChunk->num_samples; ++i) {
        if (regChunk->samples[i].timestamp >= startTs && regChunk->samples[i].timestamp <= endTs) {
            continue;
        }
        newSamples[new_count++] = regChunk->samples[i];
    }
    size_t deleted_count = regChunk->num_samples - new_count;
    free(regChunk->samples);
    regChunk->samples = newSamples;
    regChunk->num_samples = new_count;
    regChunk->base_timestamp = newSamples[0].timestamp;
    return deleted_count;
}

#define __array_reverse_inplace(arr, len)                                                          \
    __extension__({                                                                                \
        const size_t ei = len - 1;                                                                 \
        __typeof__(*arr) tmp;                                                                      \
        for (size_t _i = 0; _i < len / 2; ++_i) {                                                  \
            tmp = arr[_i];                                                                         \
            arr[_i] = arr[ei - _i];                                                                \
            arr[ei - _i] = tmp;                                                                    \
        }                                                                                          \
    })

void reverseEnrichedChunk(EnrichedChunk *enrichedChunk) {
    Samples *s = &enrichedChunk->samples;
    const unsigned int n = s->num_samples;
    const size_t vps = s->values_per_sample;
    __array_reverse_inplace(s->timestamps, n);
    /* _values is row-major: global reverse swaps rows, then per-row reverse restores agg order */
    __array_reverse_inplace(s->_values, (size_t)n * vps);
    for (unsigned int i = 0; i < n; ++i) {
        __array_reverse_inplace(Samples_values_row_ptr(s, i), vps);
    }
    enrichedChunk->rev = true;
}

// TODO: can be optimized further using binary search
void Uncompressed_ProcessChunk(const Chunk_t *chunk,
                               uint64_t start,
                               uint64_t end,
                               EnrichedChunk *enrichedChunk,
                               bool reverse) {
    const Chunk *_chunk = chunk;
    ResetEnrichedChunk(enrichedChunk);
    if (unlikely(!_chunk || _chunk->num_samples == 0 || end < start ||
                 _chunk->base_timestamp > end ||
                 _chunk->samples[_chunk->num_samples - 1].timestamp < start)) {
        return;
    }

    size_t si = _chunk->num_samples, ei = _chunk->num_samples - 1, i = 0;

    // find start index
    for (; i < _chunk->num_samples; i++) {
        if (_chunk->samples[i].timestamp >= start) {
            si = i;
            break;
        }
    }

    if (si == _chunk->num_samples) { // all TS are smaller than start
        return;
    }

    // find end index
    for (; i < _chunk->num_samples; i++) {
        if (_chunk->samples[i].timestamp > end) {
            ei = i - 1;
            break;
        }
    }

    enrichedChunk->samples.num_samples = ei - si + 1;
    if (enrichedChunk->samples.num_samples == 0) {
        return;
    }

    if (unlikely(reverse)) {
        for (i = 0; i < enrichedChunk->samples.num_samples; ++i) {
            enrichedChunk->samples.timestamps[i] = _chunk->samples[ei - i].timestamp;
            Samples_value_at(&enrichedChunk->samples, i, 0) = _chunk->samples[ei - i].value;
        }
        enrichedChunk->rev = true;
    } else {
        for (i = 0; i < enrichedChunk->samples.num_samples;
             ++i) { // use memcpy once chunk becomes columned
            enrichedChunk->samples.timestamps[i] = _chunk->samples[i + si].timestamp;
            Samples_value_at(&enrichedChunk->samples, i, 0) = _chunk->samples[i + si].value;
        }
        enrichedChunk->rev = false;
    }
    return;
}

size_t Uncompressed_GetChunkSize(const Chunk_t *chunk, bool includeStruct) {
    const Chunk *uncompChunk = chunk;
    size_t size = includeStruct ? RedisModule_MallocSize((void *)uncompChunk) +
                                      RedisModule_MallocSize(uncompChunk->samples)
                                : uncompChunk->size;
    return size;
}

typedef void (*SaveUnsignedFunc)(void *, uint64_t);
typedef void (*SaveStringBufferFunc)(void *, const char *str, size_t len);

static void Uncompressed_GenericSerialize(Chunk_t *chunk,
                                          void *ctx,
                                          SaveUnsignedFunc saveUnsigned,
                                          SaveStringBufferFunc saveStringBuffer) {
    Chunk *uncompchunk = chunk;

    saveUnsigned(ctx, uncompchunk->base_timestamp);
    saveUnsigned(ctx, uncompchunk->num_samples);
    saveUnsigned(ctx, uncompchunk->size);

    saveStringBuffer(ctx, (char *)uncompchunk->samples, uncompchunk->size);
}

void Uncompressed_SaveToRDB(Chunk_t *chunk, struct RedisModuleIO *io) {
    Uncompressed_GenericSerialize(chunk,
                                  io,
                                  (SaveUnsignedFunc)RedisModule_SaveUnsigned,
                                  (SaveStringBufferFunc)RedisModule_SaveStringBuffer);
}

/* Shared by Uncompressed_LoadFromRDB() and Uncompressed_MRDeserialize() so the RDB and inter-shard
 * wire paths cannot validate differently: both materialize a chunk from three independently
 * supplied values (num_samples, size, actual buffer length) that must agree, mirroring
 * Compressed_ValidateLoadedChunk() in compressed_chunk.c. */
static bool Uncompressed_ValidateLoadedChunk(const Chunk *uncompchunk, size_t buffer_len) {
    if (uncompchunk->samples == NULL) {
        return false;
    }
    if (uncompchunk->size != buffer_len) {
        return false; /* Size must match buffer */
    }
    /* num_samples can't exceed capacity. Written as a division so an inflated num_samples cannot
     * overflow the multiplication and wrap past the check. */
    if (uncompchunk->num_samples > uncompchunk->size / SAMPLE_SIZE) {
        return false;
    }
    return true;
}

int Uncompressed_LoadFromRDB(Chunk_t **chunk, struct RedisModuleIO *io) {
    bool err = false;
    errdefer(err, *chunk = NULL);

    Chunk *uncompchunk = (Chunk *)rts_try_calloc(1, sizeof(*uncompchunk));
    if (uncompchunk == NULL) {
        RedisModule_LogIOError(
            io, REDISMODULE_LOGLEVEL_WARNING, "Failed to allocate chunk while loading from RDB");
        err = true;
        return TSDB_ERROR;
    }
    errdefer(err, Uncompressed_FreeChunk(uncompchunk));

    uncompchunk->base_timestamp = LoadUnsigned_IOError(io, err, TSDB_ERROR);
    uncompchunk->num_samples = LoadUnsigned_IOError(io, err, TSDB_ERROR);
    uncompchunk->size = LoadUnsigned_IOError(io, err, TSDB_ERROR);
    size_t string_buffer_size;
    uncompchunk->samples =
        (Sample *)LoadStringBuffer_IOError(io, &string_buffer_size, err, TSDB_ERROR);
    if (!Uncompressed_ValidateLoadedChunk(uncompchunk, string_buffer_size)) {
        err = true;
        return TSDB_ERROR;
    }
    *chunk = (Chunk_t *)uncompchunk;

    return TSDB_OK;
}

void Uncompressed_MRSerialize(Chunk_t *chunk, WriteSerializationCtx *sctx) {
    Uncompressed_GenericSerialize(chunk,
                                  sctx,
                                  (SaveUnsignedFunc)MR_SerializationCtxWriteLongLongWrapper,
                                  (SaveStringBufferFunc)MR_SerializationCtxWriteBufferWrapper);
}

int Uncompressed_MRDeserialize(Chunk_t **chunk, ReaderSerializationCtx *sctx) {
    Chunk *uncompchunk = (Chunk *)rts_try_calloc(1, sizeof(*uncompchunk));
    if (uncompchunk == NULL) {
        *chunk = NULL;
        return TSDB_ERROR;
    }

    uncompchunk->base_timestamp = MR_SerializationCtxReadLongLongWrapper(sctx);
    uncompchunk->num_samples = MR_SerializationCtxReadLongLongWrapper(sctx);
    uncompchunk->size = MR_SerializationCtxReadLongLongWrapper(sctx);
    size_t string_buffer_size = 0;
    uncompchunk->samples = (Sample *)MR_ownedBufferFrom(sctx, &string_buffer_size);
    /* num_samples, size and the sample buffer all arrive independently over the wire. Without this
     * check an inflated num_samples makes every later chunk iteration read past the buffer, and
     * those bytes are returned to the querying client. */
    if (!Uncompressed_ValidateLoadedChunk(uncompchunk, string_buffer_size)) {
        Uncompressed_FreeChunk(uncompchunk);
        *chunk = NULL;
        return TSDB_ERROR;
    }
    *chunk = (Chunk_t *)uncompchunk;
    return TSDB_OK;
}
