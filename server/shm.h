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

// ipc:

void on_connect(cuda_ipc_session_t* session);
void on_disconnect(cuda_ipc_session_t* session);
void send(cuda_ipc_session_t* session, uint32_t msg_id, void* msg, size_t msglen);
void on_recv(cuda_ipc_session_t* session, uint32_t msg_id, void* msg, size_t msglen);

// client:
struct shm_put_key_allocate_result {
    void* handle;
    uint8_t* value;
}

int shm_put_key_allocate(uint16_t keylen, uint32_t valuelen,
                         shm_put_key_allocate_result* result);
int shm_put_key(void* handle, uint8_t *key, uint16_t keylen, uint8_t *value,
            uint32_t valuelen, uint64_t token);

struct shm_get_key_result {
    void* handle;
    uint8_t *key;
    uint8_t *value;
    uint16_t keylen;
    uint32_t valuelen;
	cuda_ipc_handle_t* ipc_handle;
}
int shm_get_key(uint8_t *key, uint16_t keylen, shm_get_key_result* result);
int shm_get_key_end(void* handle);


// server:

int shm_put_key_allocate(int put_key_allocate(uint16_t keylen, uint32_t valuelen,
                         shm_put_key_allocate_result* result));
int shm_put_key(void* handle, uint8_t *key, uint16_t keylen, uint8_t *value,
            uint32_t valuelen, uint64_t token);
int shm_put_key_failed(void* handle);

int shm_get_key(uint8_t *key, uint16_t keylen, shm_get_key_result* result);
int shm_get_key_end(void* handle);



#if defined(__cplusplus)
}
#endif

#endif /* __PRISKV_SERVER_SHM__ */
