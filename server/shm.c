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

#include "shm.h"
#include "kv.h"

typedef enum shm_msg_id {
    SHM_MSG_REQ_PUT_KEY_ALLOCATE = 0x00,
    SHM_MSG_RESP_PUT_KEY_ALLOCATE = 0x10,
    SHM_MSG_REQ_PUT_KEY = 0x01,
    SHM_MSG_RESP_PUT_KEY = 0x11,
    SHM_MSG_REQ_GET_KEY = 0x02,
    SHM_MSG_RESP_GET_KEY = 0x12,
    SHM_MSG_REQ_GET_KEY_END = 0x03,
    SHM_MSG_RESP_GET_KEY_END = 0x13,
} shm_msg_id_t;

// htobe64 htobe32 htobe16
// be16toh be32toh be64toh

void on_connect(cuda_ipc_session_t* session);
void on_disconnect(cuda_ipc_session_t* session);
void send(cuda_ipc_session_t* session, uint32_t msg_id, void* msg, size_t msglen);
void on_recv(cuda_ipc_session_t* session, uint32_t msg_id, void* msg, size_t msglen);

// client:

int shm_put_key_allocate(uint16_t keylen, uint32_t valuelen,
                        put_key_allocate_result* result) {

}
int shm_put_key(void* handle, uint8_t *key, uint16_t keylen, uint8_t *value,
            uint32_t valuelen, uint64_t token);


int shm_get_key(uint8_t *key, uint16_t keylen, shm_get_key_result* result);
int shm_get_key_end(void* handle);


// server:


cuda_ipc_handle_t* get_ipc_handle() {
    return nullptr;     // TODO
}
int allocate_ipc_mem(cuda_ipc_handle_t** ipc_handle, void** ptr, uint64_t size) {
    // TODO
    return -1;
}
void free_ipc_mem(cuda_ipc_handle_t** ipc_handle, void* ptr) {
    // TODO
}

typedef struct hash_map_entry {
    void* next;
    void* key;
    uint64_t keylen;
    void* value;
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
    map->delete_entry = delete_entry;
    map->bucket_num = bucket_num;
    map->buckets = calloc(map->bucket_num, sizeof(hash_map_bucket_t));
    for (uint64_t i = 0; i < map->bucket_num; i++) {
        map->buckets[i].next = NULL;
        pthread_spin_init(&map->buckets[i].lock, 0);
    }
    return map;
}
void* hash_map_destroy(void* map) {
    hash_map_t* map = (hash_map_t*)map;
    for (uint64_t i = 0; i < map->bucket_num; i++) {
        pthread_spin_lock(&map->buckets[i].lock);
        hash_map_entry_t* bucket = map->buckets[i].next;
        while (bucket != NULL) {
            hash_map_entry_t* next = (hash_map_entry_t*)bucket->next;
            map->delete_entry(bucket);
            bucket = next;
        }
        pthread_spin_unlock(&map->buckets[i].lock);
    }
    free(map->buckets);
    free(map);
}
int hash_map_insert(void* map, hash_map_entry_t* entry) {
    hash_map_t* map = (hash_map_t*)map;
    uint32_t hash = priskv_crc32(entry->key, entry->keylen);
    uint64_t index = hash % map->bucket_num;
    pthread_spin_lock(&map->buckets[index].lock);
    hash_map_entry_t* bucket = map->buckets[index].next;
    while (bucket != NULL) {
        if (bucket->keylen == entry->keylen && memcmp(bucket->key, entry->key, entry->keylen) == 0) {
            return -1;
        }
        bucket = (hash_map_entry_t*)bucket->next;
    }
    entry->next = map->buckets[index].next;
    map->buckets[index].next = entry;
    pthread_spin_unlock(&map->buckets[index].lock);
    return 0;
}
int hash_map_find(void* map, uint8_t* key, uint16_t keylen, hash_map_entry_t** entry) {
    hash_map_t* map = (hash_map_t*)map;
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
        bucket = (hash_map_entry_t*)bucket->next;
    }
    return -1;
}
int hash_map_delete(void* map, uint8_t* key, uint16_t keylen) {
    hash_map_t* map = (hash_map_t*)map;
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
        curr = (hash_map_entry_t*)curr->next;
    }
    pthread_spin_unlock(&map->buckets[index].lock);
    return -1;
}





typedef struct shm_allocate_value {
    hash_map_entry_t entry;
    uint64_t session_id;
    cuda_ipc_handle_t* ipc_handle;
    priskv_key* node;
    uint8_t *value;
    uint32_t valuelen;
} shm_allocate_value_t;

typedef struct shm_pinned_value {
    hash_map_entry_t entry;
    uint64_t session_id;
    priskv_key* node;
    cuda_ipc_handle_t* ipc_handle;
    uint8_t *value;
    uint32_t valuelen;
} shm_pinned_value_t;




typedef struct session_context {
    hash_map_entry_t entry;
    uint64_t id;
    hash_map_t* shm_allocate_value_map;
    hash_map_t* shm_pinned_value_map;
} session_context_t;

void delete_session_context(hash_map_entry_t* entry) {
    session_context_t* context = (session_context_t*)entry->value;
    hash_map_delete(context->shm_allocate_value_map, (uint8_t*)&context->id, sizeof(uint64_t));
    hash_map_delete(context->shm_pinned_value_map, (uint8_t*)&context->id, sizeof(uint64_t));
    free(context);
    free(entry);
}

void delete_allocate_value(hash_map_entry_t* entry) {
    shm_allocate_value_t* value = (shm_allocate_value_t*)entry->value;
    free_ipc_mem(&value->ipc_handle, value->value);
    free(value);
    free(entry);
}
void delete_pinned_value(hash_map_entry_t* entry) {
    shm_pinned_value_t* value = (shm_pinned_value_t*)entry->value;
    priskv_get_key_end(value->node);
    free(value);
    free(entry);
}



void* session_context_map = NULL;
void* priskv_ptr = NULL;

void init_shm() {
    session_context_map = hash_map_create(64, delete_session_context);
    priskv_ptr = NULL; // priskv_new_kv(...)
}

void deinit_shm() {
    hash_map_destroy(session_context_map);
    session_context_map = NULL;
    priskv_destroy_kv(priskv_ptr);
    priskv_ptr = NULL;
}

// hash_map<cuda_ipc_session_t*, session_context_t> session_context_map;
session_context_t* session_context_map_get(cuda_ipc_session_t* session) {
    session_context_t* context = NULL;
    hash_map_find(session_context_map, (uint8_t*)&session->id, sizeof(uint64_t), (hash_map_entry_t**)&context);
    if (context == NULL) {
        context = malloc(sizeof(session_context_t));
        context->entry.value = context;
        context->id = session->id;
        context->entry.key = &context->id;
        context->entry.keylen = sizeof(uint64_t);
        context->shm_allocate_value_map = hash_map_create(1024, delete_allocate_value);
        context->shm_pinned_value_map = hash_map_create(1024, delete_pinned_value);
        hash_map_insert(session_context_map, (hash_map_entry_t*)context);
    }
    return context;
}


int shm_put_key_allocate(int put_key_allocate(uint16_t keylen, uint32_t valuelen,
                         shm_put_key_allocate_result* result)) {
    shm_allocate_value_t* value = malloc(sizeof(shm_allocate_value_t));
    value->entry.value = value;
    value->entry.key = (uint8_t*)&value->entry.value;
    value->entry.keylen = sizeof(value->entry.value);
    value->session_id = token;
    value->node = NULL;
    value->value = NULL;
    value->valuelen = valuelen;
    hash_map_insert(session_context_map_get(handle)->shm_allocate_value_map, (hash_map_entry_t*)value);
    result->handle = value;
    return 0;
}
int shm_put_key(void* handle, uint8_t *key, uint16_t keylen, uint8_t *value,
            uint32_t valuelen, uint64_t token) {

}
int shm_put_key_failed(void* handle) {

}

int shm_get_key(uint8_t *key, uint16_t keylen, shm_get_key_result* result) {
    void* node;
    shm_pinned_value_t* pinned_value = NULL;
    int ret = priskv_get_key(priskv_ptr, key, keylen, &result->value, &result->valuelen, &node);
    if (ret != 0) {
        return ret;
    }
    pinned_value = malloc(sizeof(shm_pinned_value_t));
    pinned_value->entry.key = (uint8_t*)&pinned_value->value;
    pinned_value->entry.keylen = sizeof(pinned_value->value);
    pinned_value->entry.value = pinned_value;
    pinned_value->session_id = token;
    pinned_value->node = node;
    pinned_value->ipc_handle = handle;
    pinned_value->value = result->value;
    pinned_value->valuelen = result->valuelen;
    hash_map_insert(session_context_map_get(handle)->shm_pinned_value_map, (hash_map_entry_t*)pinned_value);
    result->handle = pinned_value;
    return 0;
}
int shm_get_key_end(void* handle) {
    shm_pinned_value_t* pinned_value = (shm_pinned_value_t*)handle;
    hash_map_delete(session_context_map_get(pinned_value->ipc_handle)->shm_pinned_value_map, pinned_value->entry.key, pinned_value->entry.keylen);
}
