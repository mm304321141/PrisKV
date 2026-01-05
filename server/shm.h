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

typedef struct cuda_ipc_session {
    uint64_t id;
} cuda_ipc_session_t;

typedef struct cuda_ipc_handle {
    uint64_t id;
    void* addr;
    uint64_t size;
} cuda_ipc_handle_t;

int shm_ipc_allocate(cuda_ipc_handle_t** ipc_handle, void** ptr, uint64_t size);
void shm_ipc_free(cuda_ipc_handle_t** ipc_handle, void* ptr);

// ipc:

typedef enum shm_msg_id {
    SHM_MSG_REQ_SET_KEY = 0x00,
    SHM_MSG_RESP_SET_KEY = 0x10,
    SHM_MSG_REQ_SET_KEY_END = 0x01,
    SHM_MSG_REQ_GET_KEY = 0x02,
    SHM_MSG_RESP_GET_KEY = 0x12,
    SHM_MSG_REQ_GET_KEY_END = 0x03,
} shm_msg_id_t;


void shm_on_connect(cuda_ipc_session_t* session);
void shm_on_disconnect(cuda_ipc_session_t* session);
void shm_send(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen);
void shm_on_recv(cuda_ipc_session_t* session, uint32_t msg_id, uint8_t* msg, size_t msglen);

typedef struct shm_set_key_result {
    void* handle;
    uint64_t value_off;
	cuda_ipc_handle_t ipc_handle;
} shm_set_key_result_t;

typedef struct shm_get_key_result {
    void* handle;
    uint64_t value_off;
    uint32_t valuelen;
	cuda_ipc_handle_t ipc_handle;
} shm_get_key_result_t;

// client:
#if SHM_HEADER_TYPE == SHM_HEADER_CLIENT

typedef void (*shm_set_key_cb_t)(void* ctx, cuda_ipc_session_t* session, shm_set_key_result_t* result);
typedef void (*shm_get_key_cb_t)(void* ctx, cuda_ipc_session_t* session, shm_get_key_result_t* result);

int shm_set_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, uint32_t valuelen,
              shm_set_key_cb_t cb, void* ctx);
int shm_set_key_end(cuda_ipc_session_t* session, void* handle);

int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_cb_t cb, void* ctx);
int shm_get_key_end(cuda_ipc_session_t* session, void* handle);

#endif

// server:
#if SHM_HEADER_TYPE == SHM_HEADER_SERVER

void shm_init();
void shm_destroy();

int shm_set_key(cuda_ipc_session_t* session, uint8_t *key,uint16_t keylen, uint32_t valuelen,
                         shm_set_key_result_t* result);
int shm_set_key_end(cuda_ipc_session_t* session, void* handle);

int shm_get_key(cuda_ipc_session_t* session, uint8_t *key, uint16_t keylen, shm_get_key_result_t* result);
int shm_get_key_end(cuda_ipc_session_t* session, void* handle);

#endif


#if defined(__cplusplus)
}
#endif

#endif /* __PRISKV_SERVER_SHM__ */
