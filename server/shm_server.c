// Copyright (c) 2025 ByteDance Ltd. and/or its affiliates
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/*
 * Authors:
 *   Zhao Ming <zhoming.274@bytedance.com>
 */

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <endian.h>

#include "shm.h"
#include "kv.h"

// server:

typedef struct hash_map_entry {
    void* next;
    void* key;
    uint64_t keylen;
} hash_map_entry_t;

typedef struct hash_map_bucket {
    hash_map_entry_t* next;
    pthread_spinlock_t lock;
} hash_map_bucket_t;

typedef struct hash_map {
    void (*delete_entry)(hash_map_entry_t* entry);
    hash_map_bucket_t* buckets;
    uint64_t bucket_num;
} hash_map_t;

hash_map_t* hash_map_create(uint64_t bucket_num, void (*delete_entry)(hash_map_entry_t* entry)) {
    hash_map_t* map = malloc(sizeof(hash_map_t));
    if (!map) return NULL;
    map->delete_entry = delete_entry;
    map->bucket_num = bucket_num;
    map->buckets = calloc(map->bucket_num, sizeof(hash_map_bucket_t));
    if (!map->buckets) {
        free(map);
        return NULL;
    }
    for (uint64_t i = 0; i < map->bucket_num; i++) {
        map->buckets[i].next = NULL;
        pthread_spin_init(&map->buckets[i].lock, 0);
    }
    return map;
}

void hash_map_destroy(hash_map_t* map) {
    for (uint64_t i = 0; i < map->bucket_num; i++) {
        pthread_spin_lock(&map->buckets[i].lock);
        hash_map_entry_t* bucket = map->buckets[i].next;
        while (bucket != NULL) {
            hash_map_entry_t* next = bucket->next;
            map->delete_entry(bucket);
            bucket = next;
        }
        pthread_spin_unlock(&map->buckets[i].lock);
        pthread_spin_destroy(&map->buckets[i].lock);
    }
    free(map->buckets);
    free(map);
}

int hash_map_insert(hash_map_t* map, hash_map_entry_t* entry) {
    uint32_t hash = priskv_crc32(entry->key, entry->keylen);
    uint64_t index = hash % map->bucket_num;
    pthread_spin_lock(&map->buckets[index].lock);
    hash_map_entry_t* bucket = map->buckets[index].next;
    while (bucket != NULL) {
        if (bucket->keylen == entry->keylen && memcmp(bucket->key, entry->key, entry->keylen) == 0) {
            pthread_spin_unlock(&map->buckets[index].lock);
            return -1;
        }
        bucket = bucket->next;
    }
    entry->next = map->buckets[index].next;
    map->buckets[index].next = entry;
    pthread_spin_unlock(&map->buckets[index].lock);
    return 0;
}

int hash_map_find(hash_map_t* map, uint8_t* key, uint16_t keylen, hash_map_entry_t** entry) {
    uint32_t hash = priskv_crc32(key, keylen);
    uint64_t index = hash % map->bucket_num;
    pthread_spin_lock(&map->buckets[index].lock);
    hash_map_entry_t* bucket = map->buckets[index].next;
    while (bucket != NULL) {
        if (bucket->keylen == keylen && memcmp(bucket->key, key, keylen) == 0) {
            *entry = bucket;
            pthread_spin_unlock(&map->buckets[index].lock);
            return 0;
        }
        bucket = bucket->next;
    }
    pthread_spin_unlock(&map->buckets[index].lock);
    return -1;
}

int hash_map_delete(hash_map_t* map, uint8_t* key, uint16_t keylen) {
    uint32_t hash = priskv_crc32(key, keylen);
    uint64_t index = hash % map->bucket_num;
    pthread_spin_lock(&map->buckets[index].lock);
    hash_map_entry_t* curr = map->buckets[index].next;
    hash_map_entry_t** prev = &map->buckets[index].next;
    while (curr != NULL) {
        if (curr->keylen == keylen && memcmp(curr->key, key, keylen) == 0) {
            *prev = curr->next;
            map->delete_entry(curr);
            pthread_spin_unlock(&map->buckets[index].lock);
            return 0;
        }
        prev = &curr->next;
        curr = curr->next;
    }
    pthread_spin_unlock(&map->buckets[index].lock);
    return -1;
}

typedef struct shm_keynode_holder {
    hash_map_entry_t entry;
    uint64_t session_id;
    priskv_key* node;
} shm_keynode_holder_t;

typedef struct session_context {
    hash_map_entry_t entry;
    uint64_t id;
    hash_map_t* shm_allocate_value_map;
    hash_map_t* shm_pinned_value_map;
} session_context_t;

void delete_session_context(hash_map_entry_t* entry) {
    session_context_t* context = (session_context_t*)entry;
    hash_map_destroy(context->shm_allocate_value_map);
    hash_map_destroy(context->shm_pinned_value_map);
    free(entry);
}

void delete_allocate_value(hash_map_entry_t* entry) {
    shm_keynode_holder_t* value = (shm_keynode_holder_t*)entry;
    if (value->node != NULL) {
        priskv_set_key_failed(value->node);
    }
    free(entry);
}

void delete_pinned_value(hash_map_entry_t* entry) {
    shm_keynode_holder_t* value = (shm_keynode_holder_t*)entry;
    priskv_get_key_end(value->node);
    free(entry);
}

hash_map_t* session_context_map = NULL;
void* priskv_ptr = NULL;
int shm_fd = -1;
void* key_base = NULL;
void* shm_base = NULL;
size_t shm_size = 0;

#define READ_UINT(width) \
bool shm_read_uint##width(uint8_t** msg, uint##width##_t* value, uint8_t* end) {\
    if (*msg + sizeof(uint##width##_t) > end) {\
        return false;\
    }\
    memcpy(value, *msg, sizeof(uint##width##_t));\
    *value = be##width##toh(*value);\
    *msg += sizeof(uint##width##_t);\
    return true;\
}

READ_UINT(16)
READ_UINT(32)
READ_UINT(64)

#define WRITE_UINT(width) \
bool shm_write_uint##width(uint8_t** msg, uint##width##_t value, uint8_t* end) {\
    if (*msg + sizeof(uint##width##_t) > end) {\
        return false;\
    }\
    value = htobe##width(value);\
    memcpy(*msg, &value, sizeof(uint##width##_t));\
    *msg += sizeof(uint##width##_t);\
    return true;\
}

WRITE_UINT(16)
WRITE_UINT(32)
WRITE_UINT(64)

void shm_on_connect(cuda_ipc_session_t* session) {
    // do nothing
}

void shm_on_disconnect(cuda_ipc_session_t* session) {
    hash_map_delete(session_context_map, (uint8_t*)&session->id, sizeof(uint64_t));
}

void shm_send(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen) {
    // TODO: send msg to client
}

void shm_on_recv(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen) {
    uint8_t* msg_end = msg + msglen;
    int ret;
    switch (msg_id) {
        case SHM_MSG_REQ_SET_KEY:
        {
            uint64_t cb, ctx;
            uint8_t *key;
            uint16_t keylen;
            uint32_t valuelen;
            shm_set_key_result_t result;
            uint8_t resp_buf[64];
            uint8_t* resp = resp_buf;
            uint8_t* resp_end = resp_buf + sizeof(resp_buf);

            if (!shm_read_uint64(&msg, &cb, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, &ctx, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint16(&msg, &keylen, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint32(&msg, &valuelen, msg_end)) {
               goto on_err;
            }
            if ((size_t)(msg_end - msg) < keylen + valuelen) {
               goto on_err;
            }
            key = msg;
            ret = shm_set_key(session, key, keylen, valuelen, &result);
            if (ret != 0) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, cb, resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, ctx, resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, (uint64_t)result.handle, resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, (uint64_t)(result.value - (uint8_t*)shm_base), resp_end)) {
                goto on_err;
            }
            shm_send(session, SHM_MSG_RESP_SET_KEY, resp_buf, resp - resp_buf);
        }
        break;
    case SHM_MSG_REQ_SET_KEY_END:
        {
            uint64_t handle;
            if (!shm_read_uint64(&msg, &handle, msg_end)) {
               goto on_err;
            }
            ret = shm_set_key_end(session, (void*)handle);
            if (ret != 0) {
                goto on_err;
            }
        }
        break;
    case SHM_MSG_REQ_GET_KEY:
        {
            uint64_t cb, ctx;
            uint8_t *key;
            uint16_t keylen;
            shm_get_key_result_t result;
            uint8_t resp_buf[64];
            uint8_t* resp = resp_buf;
            uint8_t* resp_end = resp_buf + sizeof(resp_buf);

            if (!shm_read_uint64(&msg, &cb, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, &ctx, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint16(&msg, &keylen, msg_end)) {
               goto on_err;
            }
            if ((size_t)(msg_end - msg) < keylen) {
               goto on_err;
            }
            key = msg;
            ret = shm_get_key(session, key, keylen, &result);
            if (ret != 0) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, cb, resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, ctx, resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, (uint64_t)result.handle, resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint64(&resp, (uint64_t)(result.value - (uint8_t*)shm_base), resp_end)) {
                goto on_err;
            }
            if (!shm_write_uint32(&resp, result.valuelen, resp_end)) {
                goto on_err;
            }
            shm_send(session, SHM_MSG_RESP_GET_KEY, resp_buf, resp - resp_buf);
        }
        break;
    case SHM_MSG_REQ_GET_KEY_END:
        {
            uint64_t handle;
            if (!shm_read_uint64(&msg, &handle, msg_end)) {
               goto on_err;
            }
            ret = shm_get_key_end(session, (void*)handle);
            if (ret != 0) {
                goto on_err;
            }
        }
        break;
    case SHM_MSG_REQ_NAME:
        {
            uint8_t resp_buf[NAME_MAX + 64];
            uint8_t* resp = resp_buf;
            uint8_t* resp_end = resp_buf + sizeof(resp_buf);
            const char* name = shm_name();
            size_t name_len = strlen(name);
            if (!shm_write_uint16(&resp, name_len, resp_end)) {
                goto on_err;
            }
            memcpy(resp, name, name_len);
            resp += name_len;
            shm_send(session, SHM_MSG_RESP_NAME, resp_buf, resp - resp_buf);
        }
            break;
    default:
        break;
    }
    return;
on_err:
    // TODO: send error msg to client
}

static char* shm_name() {
    static char shm_name[NAME_MAX + 1];
    snprintf(shm_name, NAME_MAX, "/priskv_%d", getpid());
    return shm_name;
}

void shm_init(uint32_t max_keys, uint16_t max_key_length,
              uint32_t value_block_size, uint64_t value_blocks) {
    session_context_map = hash_map_create(64, delete_session_context);
    if (!session_context_map) {
        fprintf(stderr, "Failed to create session context map\n");
        exit(EXIT_FAILURE);
    }

    key_base = calloc(max_keys, priskv_mem_key_size(max_key_length));
    if (!key_base) {
        fprintf(stderr, "Failed to allocate key base\n");
        exit(EXIT_FAILURE);
    }

    shm_size = priskv_buddy_mem_size(value_blocks, value_block_size);

    // TODO: use cuda_ipc
    const char* name = shm_name();
    shm_fd = shm_open(name, O_CREAT | O_RDWR, 0666);
    if (shm_fd == -1) {
        fprintf(stderr, "shm_open failed: %s\n", strerror(errno));
        free(key_base);
        exit(EXIT_FAILURE);
    }

    if (ftruncate(shm_fd, shm_size) == -1) {
        fprintf(stderr, "ftruncate failed: %s\n", strerror(errno));
        close(shm_fd);
        free(key_base);
        exit(EXIT_FAILURE);
    }

    shm_base = mmap(NULL, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (shm_base == MAP_FAILED) {
        fprintf(stderr, "mmap failed: %s\n", strerror(errno));
        close(shm_fd);
        free(key_base);
        exit(EXIT_FAILURE);
    }

    priskv_ptr = priskv_new_kv(key_base, shm_base, max_keys, max_key_length,
                              value_block_size, value_blocks);
    if (!priskv_ptr) {
        fprintf(stderr, "Failed to create priskv instance\n");
        shm_destroy();
        exit(EXIT_FAILURE);
    }
}

char* shm_get_priskv() {
    return priskv_ptr;
}

void shm_destroy() {
    if (session_context_map) {
        hash_map_destroy(session_context_map);
        session_context_map = NULL;
    }
    if (priskv_ptr) {
        priskv_destroy_kv(priskv_ptr);
        priskv_ptr = NULL;
    }
    if (key_base) {
        free(key_base);
        key_base = NULL;
    }
    if (shm_base) {
        munmap(shm_base, shm_size);
        shm_base = NULL;
    }
    if (shm_fd != -1) {
        close(shm_fd);
        shm_unlink(shm_name());
        shm_fd = -1;
    }
}

session_context_t* session_context_map_get(cuda_ipc_session_t* session) {
    session_context_t* context = NULL;
    hash_map_find(session_context_map, (uint8_t*)&session->id, sizeof(uint64_t), (hash_map_entry_t**)&context);
    if (context == NULL) {
        context = malloc(sizeof(session_context_t));
        if (!context) return NULL;
        context->id = session->id;
        context->entry.key = &context->id;
        context->entry.keylen = sizeof(uint64_t);
        context->shm_allocate_value_map = hash_map_create(1024, delete_allocate_value);
        context->shm_pinned_value_map = hash_map_create(1024, delete_pinned_value);
        if (!context->shm_allocate_value_map || !context->shm_pinned_value_map ||
            hash_map_insert(session_context_map, (hash_map_entry_t*)context) != 0) {
            if (context->shm_allocate_value_map) hash_map_destroy(context->shm_allocate_value_map);
            if (context->shm_pinned_value_map) hash_map_destroy(context->shm_pinned_value_map);
            free(context);
            return NULL;
        }
    }
    return context;
}

int shm_set_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, uint32_t valuelen,
                         shm_set_key_result_t* result) {
    void* node;
    uint8_t* value_ptr = NULL;
    int ret = priskv_set_key(priskv_ptr, key, keylen, &value_ptr, valuelen, PRISKV_KEY_MAX_TIMEOUT, &node);
    if (ret != 0) {
        return ret;
    }
    shm_keynode_holder_t* value = malloc(sizeof(shm_keynode_holder_t));
    if (!value) {
        priskv_set_key_failed(node);
        return -1;
    }
    value->entry.key = &value->node;
    value->entry.keylen = sizeof(value->node);
    value->session_id = session->id;
    value->node = node;

    session_context_t* context = session_context_map_get(session);
    if (!context) {
        free(value);
        priskv_set_key_failed(node);
        return -1;
    }

    hash_map_insert(context->shm_allocate_value_map, (hash_map_entry_t*)value);
    result->handle = value;
    result->value = value_ptr;
    return 0;
}

int shm_set_key_end(cuda_ipc_session_t* session, void* handle) {
    shm_keynode_holder_t* value = (shm_keynode_holder_t*)handle;
    priskv_set_key_end(value->node);
    value->node = NULL;

    session_context_t* context = session_context_map_get(session);
    if (!context) {
        return -1;
    }

    hash_map_delete(context->shm_allocate_value_map, value->entry.key, value->entry.keylen);
    return 0;
}

int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_result_t* result) {
    void* node;
    uint8_t* value_ptr;
    uint32_t valuelen;
    int ret = priskv_get_key(priskv_ptr, key, keylen, &value_ptr, &valuelen, &node);
    if (ret != 0) {
        return ret;
    }
    shm_keynode_holder_t* value = malloc(sizeof(shm_keynode_holder_t));
    if (!value) {
        priskv_get_key_end(node);
        return -1;
    }
    value->entry.key = &value->node;
    value->entry.keylen = sizeof(value->node);
    value->session_id = session->id;
    value->node = node;

    session_context_t* context = session_context_map_get(session);
    if (!context) {
        free(value);
        priskv_get_key_end(node);
        return -1;
    }

    hash_map_insert(context->shm_pinned_value_map, (hash_map_entry_t*)value);
    result->handle = value;
    result->value = value_ptr;
    result->valuelen = valuelen;
    return 0;
}

int shm_get_key_end(cuda_ipc_session_t* session, void* handle) {
    shm_keynode_holder_t* value = (shm_keynode_holder_t*)handle;

    session_context_t* context = session_context_map_get(session);
    if (!context) {
        return -1;
    }

    hash_map_delete(context->shm_pinned_value_map, value->entry.key, value->entry.keylen);
    return 0;
}