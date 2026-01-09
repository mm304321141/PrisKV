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

// client:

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

int shm_fd = -1;
size_t shm_size = 0;
void* shm_base = NULL;

static void shm_client_open(const char* shm_name) {
    // TODO: use cuda_ipc
    shm_fd = shm_open(shm_name, O_RDWR, 0666);
    if (shm_fd == -1) {
        exit(EXIT_FAILURE);
    }
    struct stat sb;
    int ret = fstat(shm_fd, &sb);
    if (ret == -1) {
        exit(EXIT_FAILURE);
    }
    shm_size = sb.st_size;
    shm_base = mmap(NULL, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (shm_base == MAP_FAILED) {
        exit(EXIT_FAILURE);
    }
}

void shm_on_connect(cuda_ipc_session_t* session) {
    shm_send(session, SHM_MSG_REQ_NAME, "", 0);
}

void shm_on_disconnect(cuda_ipc_session_t* session) {
    // do nothing
}

void shm_send(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen) {
    // TODO: send msg to server
}

void shm_on_recv(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen) {
    uint8_t* msg_end = msg + msglen;
    switch (msg_id) {
        case SHM_MSG_RESP_SET_KEY:
        {
            uint64_t cb_val, ctx_val;
            uint64_t value_off;
            shm_set_key_result_t result;

            if (!shm_read_uint64(&msg, &cb_val, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, &ctx_val, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, (uint64_t*)&result.handle, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, &value_off, msg_end)) {
               goto on_err;
            }
            result.value = (uint8_t*)shm_base + value_off;
            shm_set_key_cb_t callback = (shm_set_key_cb_t)(void*)cb_val;
            callback((void*)ctx_val, session, &result);
        }
        break;
    case SHM_MSG_RESP_GET_KEY:
        {
            uint64_t cb_val, ctx_val;
            uint64_t value_off;
            shm_get_key_result_t result;

            if (!shm_read_uint64(&msg, &cb_val, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, &ctx_val, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, (uint64_t*)&result.handle, msg_end)) {
               goto on_err;
            }
            if (!shm_read_uint64(&msg, &value_off, msg_end)) {
               goto on_err;
            }
            result.value = (uint8_t*)shm_base + value_off;
            if (!shm_read_uint32(&msg, &result.valuelen, msg_end)) {
               goto on_err;
            }
            shm_get_key_cb_t callback = (shm_get_key_cb_t)(void*)cb_val;
            callback((void*)ctx_val, session, &result);
        }
        break;
    case SHM_MSG_RESP_NAME:
        {
            uint16_t name_len;
            if (!shm_read_uint16(&msg, &name_len, msg_end)) {
                goto on_err;
            }
            if (msg + name_len > msg_end) {
                goto on_err;
            }
            char name[name_len + 1];
            memcpy(name, msg, name_len);
            name[name_len] = '\0';
            msg += name_len;
            shm_client_open(name);
        }
        break;
    default:
        break;
    }
    return;
on_err:
    // TODO: send error msg to server ?
}

int shm_set_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, uint32_t valuelen,
                        shm_set_key_cb_t cb, void* ctx) {
    uint8_t req_buf[128];
    uint8_t* req_malloc = NULL;
    uint8_t* req_begin = req_buf;
    uint8_t* req = req_buf;
    uint8_t* req_end = req_buf + sizeof(req_buf);
    if (keylen + 64 > sizeof(req_buf)) {
        req_malloc = malloc(keylen + 64);
        req_begin = req_malloc;
        if (!req_malloc) {
            goto on_err;
        }
        req = req_malloc;
        req_end = req + keylen + 64;
    }
    if (!shm_write_uint64(&req, (uint64_t)(void*)cb, req_end)) {
        goto on_err;
    }
    if (!shm_write_uint64(&req, (uint64_t)ctx, req_end)) {
        goto on_err;
    }
    if (!shm_write_uint16(&req, keylen, req_end)) {
        goto on_err;
    }
    if (!shm_write_uint32(&req, valuelen, req_end)) {
        goto on_err;
    }
    memcpy(req, key, keylen);
    req += keylen;
    shm_send(session, SHM_MSG_REQ_SET_KEY, req_begin, req - req_begin);
    if (req_malloc) {
        free(req_malloc);
    }
    return 0;
on_err:
    if (req_malloc) {
        free(req_malloc);
    }
    return -1;
}

int shm_set_key_end(cuda_ipc_session_t* session, void* handle) {
    uint8_t req_buf[64];
    uint8_t* req = req_buf;
    uint8_t* req_end = req_buf + sizeof(req_buf);
    if (!shm_write_uint64(&req, (uint64_t)handle, req_end)) {
        return -1;
    }
    shm_send(session, SHM_MSG_REQ_SET_KEY_END, req_buf, req - req_buf);
    return 0;
}

int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_cb_t cb, void* ctx) {
    uint8_t req_buf[128];
    uint8_t* req_malloc = NULL;
    uint8_t* req_begin = req_buf;
    uint8_t* req = req_buf;
    uint8_t* req_end = req_buf + sizeof(req_buf);
    if (keylen + 64 > sizeof(req_buf)) {
        req_malloc = malloc(keylen + 64);
        req_begin = req_malloc;
        if (!req_malloc) {
            goto on_err;
        }
        req = req_malloc;
        req_end = req + keylen + 64;
    }
    if (!shm_write_uint64(&req, (uint64_t)(void*)cb, req_end)) {
        goto on_err;
    }
    if (!shm_write_uint64(&req, (uint64_t)ctx, req_end)) {
        goto on_err;
    }
    if (!shm_write_uint16(&req, keylen, req_end)) {
        goto on_err;
    }
    memcpy(req, key, keylen);
    req += keylen;
    shm_send(session, SHM_MSG_REQ_GET_KEY, req_begin, req - req_begin);
    if (req_malloc) {
        free(req_malloc);
    }
    return 0;
on_err:
    if (req_malloc) {
        free(req_malloc);
    }
    return -1;
}

int shm_get_key_end(cuda_ipc_session_t* session, void* handle) {
    uint8_t req_buf[64];
    uint8_t* req = req_buf;
    uint8_t* req_end = req_buf + sizeof(req_buf);
    if (!shm_write_uint64(&req, (uint64_t)handle, req_end)) {
        return -1;
    }
    shm_send(session, SHM_MSG_REQ_GET_KEY_END, req_buf, req - req_buf);
    return 0;
}