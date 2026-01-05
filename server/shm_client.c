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

// htobe64 htobe32 htobe16
// be16toh be32toh be64toh

void on_connect(cuda_ipc_session_t* session);
void on_disconnect(cuda_ipc_session_t* session);
void send(cuda_ipc_session_t* session, uint32_t msg_id, void* msg, size_t msglen);
void on_recv(cuda_ipc_session_t* session, uint32_t msg_id, void* msg, size_t msglen);

typedef enum shm_msg_id {
    SHM_MSG_REQ_SET_KEY = 0x00,
    SHM_MSG_RESP_SET_KEY = 0x10,
    SHM_MSG_REQ_SET_KEY_END = 0x01,
    SHM_MSG_RESP_SET_KEY_END = 0x11,
    SHM_MSG_REQ_GET_KEY = 0x02,
    SHM_MSG_RESP_GET_KEY = 0x12,
    SHM_MSG_REQ_GET_KEY_END = 0x03,
    SHM_MSG_RESP_GET_KEY_END = 0x13,
} shm_msg_id_t;

// client:

int shm_set_key(cuda_ipc_session_t* session, uint16_t keylen, uint32_t valuelen,
                        shm_set_key_result* result) {

}
int shm_set_key_end(cuda_ipc_session_t* session, void* handle, uint8_t *key, uint16_t keylen, uint8_t *value,
            uint32_t valuelen, uint64_t token);


int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_result* result);
int shm_get_key_end(cuda_ipc_session_t* session, void* handle);


// server:


cuda_ipc_handle_t* get_ipc_handle() {
    return nullptr;     // TODO
}
int shm_ipc_allocate(cuda_ipc_handle_t** ipc_handle, void** ptr, uint64_t size) {
    // TODO
    return -1;
}
void shm_ipc_free(cuda_ipc_handle_t** ipc_handle, void* ptr) {
    // TODO
}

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
    hash_map_delete(context->shm_allocate_value_map, (uint8_t*)&context->id, sizeof(uint64_t));
    hash_map_delete(context->shm_pinned_value_map, (uint8_t*)&context->id, sizeof(uint64_t));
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
        context->id = session->id;
        context->entry.key = &context->id;
        context->entry.keylen = sizeof(uint64_t);
        context->shm_allocate_value_map = hash_map_create(1024, delete_allocate_value);
        context->shm_pinned_value_map = hash_map_create(1024, delete_pinned_value);
        hash_map_insert(session_context_map, (hash_map_entry_t*)context);
    }
    return context;
}


int shm_set_key(cuda_ipc_session_t* session, uint8_t *key,uint16_t keylen, uint32_t valuelen,
                         shm_set_key_result* result) {
    void* node;
    uint8_t* value_ptr = NULL;
    int ret = priskv_set_key(priskv_ptr, key, keylen, &value_ptr, valuelen, PRISKV_KEY_MAX_TIMEOUT, &node);
    if (ret != 0) {
        return ret;
    }
    shm_keynode_holder_t* value = malloc(sizeof(shm_keynode_holder_t));
    value->entry.value = value;
    value->entry.key = (uint8_t*)&value->entry.value;
    value->entry.keylen = sizeof(value->entry.value);
    value->session_id = session->id;
    value->node = node;
    hash_map_insert(session_context_map_get(session)->shm_allocate_value_map, (hash_map_entry_t*)value);
    result->handle = value;
    result->value_off = priskv_pointer_to_value(priskv_ptr, value_ptr);
    result->ipc_handle = get_ipc_handle();
    return 0;
}
int shm_set_key_end(cuda_ipc_session_t* session, void* handle) {
    shm_keynode_holder_t* value = (shm_keynode_holder_t*)handle;
    priskv_set_key_end(value->node);
    value->node = NULL;
    hash_map_delete(session_context_map_get(session)->shm_allocate_value_map, value->entry.key, value->entry.keylen);
}

int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_result* result) {
    void* node;
    shm_keynode_holder_t* value = NULL;
    int ret = priskv_get_key(priskv_ptr, key, keylen, &result->value, &result->valuelen, &node);
    if (ret != 0) {
        return ret;
    }
    value = malloc(sizeof(shm_keynode_holder_t));
    value->entry.key = (uint8_t*)&value->value;
    value->entry.keylen = sizeof(value->value);
    value->entry.value = value;
    value->session_id = session->id;
    value->node = node;
    hash_map_insert(session_context_map_get(session)->shm_pinned_value_map, (hash_map_entry_t*)value);
    result->handle = value;
    result->value_off = priskv_pointer_to_value(priskv_ptr, result->value);
    result->valuelen = value->valuelen;
    result->ipc_handle = get_ipc_handle();
    return 0;
}
int shm_get_key_end(cuda_ipc_session_t* session, void* handle) {
    shm_pinned_value_t* pinned_value = (shm_pinned_value_t*)handle;
    hash_map_delete(session_context_map_get(session)->shm_pinned_value_map, pinned_value->entry.key, pinned_value->entry.keylen);
}
