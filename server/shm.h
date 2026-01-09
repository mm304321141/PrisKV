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

#ifndef __PRISKV_SERVER_SHM__
#define __PRISKV_SERVER_SHM__

#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <fcntl.h>
#include <unistd.h>

#define SHM_HEADER_CLIENT 1
#define SHM_HEADER_SERVER 2

// define SHM_HEADER_TYPE as SHM_HEADER_CLIENT or SHM_HEADER_SERVER before including this file
#if !defined(SHM_HEADER_TYPE) || (SHM_HEADER_TYPE != SHM_HEADER_CLIENT && SHM_HEADER_TYPE != SHM_HEADER_SERVER)
#error "SHM_HEADER_TYPE must be defined as SHM_HEADER_CLIENT or SHM_HEADER_SERVER"
#endif

#if defined(__cplusplus)
extern "C"
{
#endif

#include <stdint.h>
#include <stdbool.h>  // 添加 bool 类型支持

#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>

// 添加缺少的类型定义
typedef struct cuda_ipc_session {
    uint64_t id;
} cuda_ipc_session_t;

typedef struct cuda_ipc_handle {
    uint64_t id;
    // 其他可能的字段...
} cuda_ipc_handle_t;

// ipc:

typedef enum shm_msg_id {
    SHM_MSG_REQ_SET_KEY = 0x00,
    SHM_MSG_RESP_SET_KEY = 0x10,
    SHM_MSG_REQ_SET_KEY_END = 0x01,
    SHM_MSG_REQ_GET_KEY = 0x02,
    SHM_MSG_RESP_GET_KEY = 0x12,
    SHM_MSG_REQ_GET_KEY_END = 0x03,
    SHM_MSG_REQ_NAME = 0x04,
    SHM_MSG_RESP_NAME = 0x14,
} shm_msg_id_t;

void shm_on_connect(cuda_ipc_session_t* session);
void shm_on_disconnect(cuda_ipc_session_t* session);
void shm_send(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen);
void shm_on_recv(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen);

typedef struct shm_set_key_result {
    void* handle;
    uint8_t* value;
} shm_set_key_result_t;

typedef struct shm_get_key_result {
    void* handle;
    uint8_t* value;
    uint32_t valuelen;
} shm_get_key_result_t;

// client:
#if SHM_HEADER_TYPE == SHM_HEADER_CLIENT

typedef void (*shm_set_key_cb_t)(void* ctx, cuda_ipc_session_t* session, shm_set_key_result_t* result);
typedef void (*shm_get_key_cb_t)(void* ctx, cuda_ipc_session_t* session, shm_get_key_result_t* result);

// 修改函数原型，使其与客户端实现匹配
int shm_client_init(cuda_ipc_session_t* session);  // 重命名以避免冲突
int shm_set_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, uint32_t valuelen,
              shm_set_key_cb_t cb, void* ctx);
int shm_set_key_end(cuda_ipc_session_t* session, void* handle);
int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_cb_t cb, void* ctx);
int shm_get_key_end(cuda_ipc_session_t* session, void* handle);

#endif

// server:
#if SHM_HEADER_TYPE == SHM_HEADER_SERVER

void shm_init(uint32_t max_keys, uint16_t max_key_length, uint32_t value_block_size, uint64_t value_blocks);
void* shm_get_priskv();
void shm_destroy();

int shm_set_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, uint32_t valuelen,
                         shm_set_key_result_t* result);
int shm_set_key_end(cuda_ipc_session_t* session, void* handle);
int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_result_t* result);
int shm_get_key_end(cuda_ipc_session_t* session, void* handle);

#endif

#if defined(__cplusplus)
}
#endif

#endif /* __PRISKV_SERVER_SHM__ */