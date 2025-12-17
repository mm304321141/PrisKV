#include "transport.h"

#include <inttypes.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/epoll.h>

#include "priskv-protocol.h"
#include "priskv-protocol-helper.h"
#include "priskv-log.h"
#include "priskv-utils.h"
#include "priskv-threads.h"
#include "priskv-event.h"
#include "priskv-ucx.h"
#include "acl.h"
#include "memory.h"
#include "kv.h"
#include "backend/backend.h"
#include "transport.h"
#include "uthash.h"

extern priskv_threadpool *g_threadpool;

static priskv_transport_server g_ucx_server = {
    .epollfd = -1,
    .context = NULL,
};

static uint32_t priskv_ucx_max_rw_size = 1024 * 1024 * 1024;

// forward declaration
priskv_transport_driver priskv_transport_driver_ucx;
static inline void priskv_ucx_free_ctrl_buffer(priskv_transport_conn *conn);

static inline uint32_t priskv_ucx_wr_size(priskv_transport_conn *client)
{
    return client->conn_cap.max_inflight_command * (2 + client->conn_cap.max_sgl);
}

/* use 64 bytes aligned request buffer. */
static inline unsigned int priskv_ucx_request_size_aligned(priskv_transport_conn *conn)
{
    uint16_t s = priskv_request_size(conn->conn_cap.max_sgl, conn->conn_cap.max_key_length);
    s += sizeof(conn);

    return ALIGN_UP(s, 64);
}

#define PRISKV_UCX_RESPONSE_FREE_STATUS 0xffff
static inline int priskv_ucx_response_free(priskv_response *resp)
{
    if (resp->status == PRISKV_UCX_RESPONSE_FREE_STATUS) {
        return -EPROTO;
    }

    resp->status = PRISKV_UCX_RESPONSE_FREE_STATUS;
    return 0;
}

static inline uint64_t priskv_ucx_cm_cap_pack(priskv_cm_cap *cap)
{
    return (uint64_t)htobe16(cap->version) << 48 |
           (uint64_t)htobe16(cap->max_sgl) << 32 |
           (uint64_t)htobe16(cap->max_key_length) << 16 |
           (uint64_t)htobe16(cap->max_inflight_command);
}

static inline void priskv_ucx_cm_cap_unpack(uint64_t packed, priskv_cm_cap *cap)
{
    cap->version = be16toh((uint16_t)(packed >> 48));
    cap->max_sgl = be16toh((uint16_t)(packed >> 32));
    cap->max_key_length = be16toh((uint16_t)(packed >> 16));
    cap->max_inflight_command = be16toh((uint16_t)packed);
}

static int priskv_ucx_init(void)
{
    int ret = 0;
    g_ucx_server.context = priskv_ucx_context_init(0);
    if (g_ucx_server.context == NULL) {
        PRISKV_LOG_ERROR("ucx context init failed");
        return -1;
    }

    return 0;
}

static void priskv_ucx_recv_req_cb(ucs_status_t status, ucs_tag_t sender_tag, size_t length, void *arg)
{
    if (ucs_unlikely(arg == NULL)) {
        priskv_log_error("UCX: priskv_ucx_recv_req_cb, arg is NULL\n");
        return;
    }

    priskv_request *req = arg;
    size_t req_buf_size = priskv_ucx_request_size_aligned(conn);

    priskv_transport_conn *conn;
    memcpy(&conn, req + req_buf_size - sizeof(conn), sizeof(conn));

    if (status != UCS_OK) {
        priskv_log_error("UCX: priskv_ucx_recv_req_cb, status: %s, req: %p\n",
                         ucs_status_string(status), arg);
        priskv_transport_mark_client_closed(conn);
        return;
    }

    struct timeval server_metadata_recv_time;

    gettimeofday(&server_metadata_recv_time, NULL);
    req->runtime.server_metadata_recv_time = server_metadata_recv_time;

    if (priskv_transport_handle_recv(&priskv_transport_driver_ucx, conn, req, length)) {
        priskv_transport_mark_client_closed(conn);
    }
}

static int priskv_ucx_recv_req(priskv_transport_conn *conn, uint8_t *req)
{
    priskv_transport_mem *rmem = &conn->rmem[PRISKV_TRANSPORT_MEM_REQ];
    uint16_t req_buf_size = priskv_ucx_request_size_aligned(conn);

    assert((req >= rmem->buf) && (req < rmem->buf + rmem->buf_size));

    priskv_log_debug("UCX: priskv_ucx_ep_post_tag_recv addr %p, length %d\n", req, req_buf_size);
    // store conn pointer at the end of req buffer
    memcpy(req + req_buf_size - sizeof(conn), &conn, sizeof(conn));
    ucs_status_ptr_t handle = priskv_ucx_ep_post_tag_recv(
        conn->ep, req, req_buf_size, PRISKV_PROTO_TAG_CTRL, priskv_ucx_recv_req_cb, req);
    if (UCS_PTR_IS_ERR(handle)) {
        ucs_status_t status = UCS_PTR_STATUS(handle);
        priskv_log_error("UCX: <%s - %s> priskv_ucx_ep_post_tag_recv failed, status: %s\n",
                         conn->local_addr, conn->peer_addr, ucs_status_string(status));
        return -EIO;
    } else if (UCS_PTR_IS_PTR(handle)) {
        // still in progress
        HASH_ADD_PTR(conn->inflight_reqs, handle, (priskv_ucx_request *)handle);
    } else {
        // Operation completed immediately
    }

    return req_buf_size;
}

static void priskv_ucx_ep_close_cb(ucs_status_t status, void *arg)
{
    priskv_transport_conn *client = arg;
    priskv_log_error("UCX: <%s - %s> ep close, cid %d, status: %s\n",
                     client->local_addr, client->peer_addr, client->cid,
                     ucs_status_string(status));
    priskv_transport_mark_client_closed(client);
}

static void priskv_ucx_send_cap_cb(ucs_status_t status, void *arg)
{
    priskv_transport_conn *client = arg;
    if (status != UCS_OK) {
        priskv_log_error("UCX: <%s - %s> send capability failed, cid %d, status: %s\n",
                         client->local_addr, client->peer_addr, client->cid,
                         ucs_status_string(status));
        priskv_transport_mark_client_closed(client);
        return;
    }
}

static inline int priskv_ucx_verify_conn_cap(priskv_transport_conn_cap *client,
                                             priskv_transport_conn_cap *listener, uint64_t *val)
{
    if (!client->max_sgl) {
        client->max_sgl = listener->max_sgl;
    } else if (client->max_sgl > listener->max_sgl) {
        *val = listener->max_sgl;
        return PRISKV_CM_REJ_STATUS_INVALID_SGL;
    }

    if (!client->max_key_length) {
        client->max_key_length = listener->max_key_length;
    } else if (client->max_key_length > listener->max_key_length) {
        *val = listener->max_key_length;
        return PRISKV_CM_REJ_STATUS_INVALID_KEY_LENGTH;
    }

    if (!client->max_inflight_command) {
        client->max_inflight_command = listener->max_inflight_command;
    } else if (client->max_inflight_command > listener->max_inflight_command) {
        *val = listener->max_inflight_command;
        return PRISKV_CM_REJ_STATUS_INVALID_INFLIGHT_COMMAND;
    }

    return 0;
}

static void priskv_ucx_conn_cb(priskv_ucx_conn_request *conn_request, void *arg)
{
    priskv_transport_conn *listener = arg;
    priskv_cm_status status;
    uint64_t value = 0;

    priskv_transport_conn *client = calloc(1, sizeof(priskv_transport_conn));
    assert(client);
    client->ep = NULL;
    client->inflight_reqs = NULL;
    client->c.listener = listener;
    client->c.thread = NULL;
    client->c.closing = false;
    list_node_init(&client->c.node);
    pthread_spin_init(&client->lock, 0);

    const char *local_addr = listener->listener->addr;
    const char *peer_addr = conn_request->peer_addr;
    snprintf(client->local_addr, PRISKV_ADDR_LEN, "%s", local_addr);
    snprintf(client->peer_addr, PRISKV_ADDR_LEN, "%s", peer_addr);

    pthread_spin_lock(&listener->lock);
    list_add_tail(&listener->s.head, &client->c.node);
    client->cid = listener->s.nclients;
    listener->s.nclients++;
    pthread_spin_unlock(&listener->lock);

    /* #step0, ACL verification */
    if (priskv_acl_verify(&conn_request->attr.client_address)) {
        priskv_log_error("UCX: <%s - %s> ACL verification failed, cid %d\n", local_addr, peer_addr,
                         client->cid);
        status = PRISKV_CM_REJ_STATUS_ACL_REFUSE;
        value = 0;
        goto rej;
    }

    uint64_t peer_cap_packed = conn_request->attr.client_id;
    priskv_ucx_cm_cap_unpack(peer_cap_packed, &client->conn_cap);

    if (client->conn_cap.version != PRISKV_CM_VERSION) {
        status = PRISKV_CM_REJ_STATUS_INVALID_VERSION;
        value = PRISKV_CM_VERSION;
        goto rej;
    }

    priskv_log_info("UCX: <%s - %s> incoming connect request - cid %d, version %d, max_sgl %d, "
                    "max_key_length %d, max_inflight_command %d\n",
                    local_addr, peer_addr, client->cid, client->conn_cap.version, client->conn_cap.max_sgl,
                    client->conn_cap.max_key_length, client->conn_cap.max_inflight_command);

    status = priskv_ucx_verify_conn_cap(&client->conn_cap, &listener->conn_cap, &value);
    if (status) {
        goto rej;
    }

    client->ep = priskv_ucx_listener_accept(listener->listener, conn_request,
                                            priskv_ucx_ep_close_cb, client);
    if (client->ep == NULL) {
        priskv_log_error("UCX: <%s - %s> accept failed, cid %d\n", local_addr, peer_addr,
                         client->cid);
        conn_request = NULL;
        status = PRISKV_CM_REJ_STATUS_SERVER_ERROR;
        goto rej;
    }

    /* #step2, handshake */
    size_t cap_len = sizeof(listener->conn_cap_be);
    ucs_status_ptr_t handle =
        priskv_ucx_ep_post_tag_send(client->ep, &listener->conn_cap_be, cap_len,
                                    PRISKV_PROTO_TAG_CAP, priskv_ucx_send_cap_cb, client);

    if (UCS_PTR_IS_ERR(handle)) {
        priskv_log_error("UCX: <%s - %s> post send capability failed, cid %d, status: %s\n",
                         local_addr, peer_addr, client->cid,
                         ucs_status_string(UCS_PTR_STATUS(handle)));
        status = PRISKV_CM_REJ_STATUS_SERVER_ERROR;
        goto rej;
    } else if (UCS_PTR_IS_PTR(handle)) {
        // still in progress
    } else {
        // Operation completed immediately
        priskv_log_debug("UCX: <%s - %s> send capability completed immediately, cid %d\n",
                         local_addr, peer_addr, client->cid);
    }

    /* #step3, create related resources */
    if (priskv_ucx_new_ctrl_buffer(client)) {
        priskv_log_error("UCX: <%s - %s> create ctrl buffer failed, cid %d\n", local_addr,
                         peer_addr, client->cid);
        status = PRISKV_CM_REJ_STATUS_SERVER_ERROR;
        goto rej;
    }

    /* #step4, post tag recv */
    uint32_t wr_size = priskv_ucx_wr_size(client);
    uint8_t *recv_req = client->rmem[PRISKV_TRANSPORT_MEM_REQ].buf;
    for (uint16_t i = 0; i < wr_size; i++) {
        int recvsize = priskv_ucx_recv_req(client, recv_req);
        if (recvsize < 0) {
            status = PRISKV_CM_REJ_STATUS_SERVER_ERROR;
            goto rej;
        }

        recv_req += recvsize;
    }

    priskv_log_info("UCX: <%s - %s> accept connect request, cid %d\n", local_addr, peer_addr,
                    client->cid);

    /* #step5, initialize KV of client */
    client->value_base = listener->value_base;
    client->kv = listener->kv;
    client->value_memh = listener->value_memh;
    client->worker = client->ep->worker;

    /* use the idlest worker thread to drive the progress */
    priskv_set_fd_handler(client->worker->efd, priskv_ucx_worker_progress, NULL, client->worker);
    client->c.thread = priskv_threadpool_find_iothread(g_threadpool);
    priskv_thread_add_event_handler(client->c.thread, client->worker->efd);

    priskv_log_notice("UCX: <%s - %s> established\n", local_addr, peer_addr);
    priskv_log_debug("UCX: <%s - %s> assign fd %d to thread %d\n", local_addr, peer_addr,
                     client->worker->efd, client->c.thread);
    return;

rej:
    priskv_log_warn("UCX: <%s - %s> %s, reject, cid %d\n", local_addr, peer_addr,
                    priskv_cm_status_str(status), client->cid);
    if (conn_request) {
        priskv_ucx_listener_reject(listener->listener, conn_request);
    }
    priskv_transport_mark_client_closed(client);
}

static int priskv_ucx_listen_one(char *addr, int port, void *kv, priskv_transport_conn_cap *cap)
{
    int ret = 0;
    priskv_transport_conn *listener = &g_ucx_server.listeners[g_ucx_server.nlisteners];
    listener->worker = priskv_ucx_worker_create(g_ucx_server.context);
    if (listener->worker == NULL) {
        PRISKV_LOG_ERROR("ucx worker create failed");
        return -1;
    }

    listener->listener =
        priskv_ucx_listener_create(listener->worker, addr, port, priskv_ucx_conn_cb, listener);
    if (listener->listener == NULL) {
        PRISKV_LOG_ERROR("ucx listener create failed");
        ret = -1;
        goto error;
    }

    uint8_t *value_base = priskv_get_value_base(kv);
    assert(value_base);
    uint64_t size = priskv_get_value_blocks(kv) * priskv_get_value_block_size(kv);
    assert(size);
    listener->value_memh =
        priskv_ucx_mmap(listener->worker->context, value_base, size, UCS_MEMORY_TYPE_HOST);
    if (!listener->value_memh) {
        ret = -1;
        priskv_log_error(
            "UCX: failed to reg MR for value: %m [%p, %p], value block %ld, value block size %d\n",
            value_base, value_base + size, priskv_get_value_blocks(kv),
            priskv_get_value_block_size(kv));
        goto error;
    }

    priskv_log_debug("UCX: Value buffer %p, length %ld\n", value_base, size);

    listener->value_base = value_base;
    listener->kv = kv;
    listener->conn_cap = *cap;
    listener->conn_cap.capacity = size;
    listener->conn_cap_be = {
        .version = htobe16(PRISKV_CM_VERSION),
        .max_sgl = htobe16(cap->max_sgl),
        .max_key_length = htobe16(cap->max_key_length),
        .max_inflight_command = htobe16(cap->max_inflight_command),
        .capacity = htobe64(cap->capacity),
    };
    listener->s.nclients = 0;
    list_head_init(&listener->s.head);
    pthread_spin_init(&listener->lock, 0);

    priskv_log_info("UCX: <%s> listener starts\n", listener->listener->addr);

    g_ucx_server.nlisteners++;
    return 0;

error:
    if (listener->value_memh) {
        priskv_ucx_munmap(listener->value_memh);
    }

    if (listener->listener) {
        priskv_ucx_listener_destroy(listener->listener);
    }

    if (listener->worker) {
        priskv_ucx_worker_destroy(listener->worker);
    }

    return ret;
}

static int priskv_ucx_listen(char **addrs, int naddrs, int port, void *kv, priskv_transport_conn_cap *cap)
{
    priskv_transport_conn *listener;
    ucs_status_t status;
    int efd;

    for (int i = 0; i < naddrs; i++) {
        int ret = priskv_ucx_listen_one(addr[i], port, kv, cap);
        if (ret) {
            return ret;
        }
    }

    g_ucx_server.kv = kv;

    g_ucx_server.epollfd = epoll_create(g_ucx_server.nlisteners);
    if (g_ucx_server.epollfd == -1) {
        priskv_log_error("UCX: failed to create epoll fd %m\n");
        return -1;
    }

    for (int i = 0; i < g_ucx_server.nlisteners; i++) {
        listener = &g_ucx_server.listeners[i];

        efd = listener->worker->efd;
        priskv_set_fd_handler(efd, priskv_ucx_worker_progress, NULL, listener->worker);
        if (priskv_add_event_fd(g_ucx_server.epollfd, efd)) {
            priskv_log_error("UCX: failed to add listen fd into epoll fd %m\n");
            return -1;
        }

        priskv_log_notice("UCX: <%s> ready\n", listener->listener->addr);
    }

    return 0;
}

static int priskv_ucx_get_fd(void)
{
    return g_ucx_server.epollfd;
}

static void *priskv_ucx_get_kv(void)
{
    return g_ucx_server.kv;
}

static int priskv_ucx_mem_new(priskv_transport_conn *conn, priskv_transport_mem *rmem,
                              const char *name, uint32_t size)
{
    bool guard = true; /* always enable memory guard */
    uint8_t *buf;
    int ret;

    buf = priskv_mem_malloc(size, guard);
    if (!buf) {
        priskv_log_error("UCX: failed to allocate %s buffer: %m\n", name);
        ret = -ENOMEM;
        goto error;
    }

    rmem->memh = priskv_ucx_mmap(conn->worker, buf, size, UCS_MEMORY_TYPE_HOST);
    if (!rmem->memh) {
        priskv_log_error("UCX: failed to reg MR for %s buffer: %m\n", name);
        ret = -errno;
        goto free_mem;
    }

    strncpy(rmem->name, name, PRISKV_TRANSPORT_MEM_NAME_LEN - 1);
    rmem->buf = buf;
    rmem->buf_size = size;

    priskv_log_info("UCX: new rmem %s, size %d\n", name, size);
    priskv_log_debug("UCX: new rmem %s, buf %p\n", name, buf);
    return 0;

free_mem:
    priskv_mem_free(rmem->buf, rmem->buf_size, guard);

error:
    memset(rmem, 0x00, sizeof(priskv_transport_mem));

    return ret;
}

static inline void priskv_ucx_mem_free(priskv_transport_conn *conn, priskv_transport_mem *rmem)
{
    if (rmem->memh) {
        priskv_ucx_unmap(rmem->memh);
        rmem->memh = NULL;
    }

    if (rmem->buf) {
        priskv_log_debug("UCX: free rmem %s, buf %p\n", rmem->name, rmem->buf);
        priskv_mem_free(rmem->buf, rmem->buf_size, true);
    }

    priskv_log_info("UCX: free rmem %s, size %d\n", rmem->name, rmem->buf_size);
    memset(rmem, 0x00, sizeof(priskv_transport_mem));
}

static int priskv_ucx_new_ctrl_buffer(priskv_transport_conn *conn)
{
    uint16_t size;
    uint32_t buf_size;

    /* #step 1, prepare buffer & MR for request from client */
    size = priskv_ucx_request_size_aligned(conn);
    buf_size = (uint32_t)size * priskv_ucx_wr_size(conn);
    if (priskv_ucx_mem_new(conn, &conn->rmem[PRISKV_TRANSPORT_MEM_REQ], "Request", buf_size)) {
        goto error;
    }

    /* #step 2, prepare buffer & MR for response to client */
    size = sizeof(priskv_response);
    buf_size = size * priskv_ucx_wr_size(conn);
    if (priskv_ucx_mem_new(conn, &conn->rmem[PRISKV_TRANSPORT_MEM_RESP], "Response", buf_size)) {
        goto error;
    }

    for (uint16_t i = 0; i < priskv_ucx_wr_size(conn); i++) {
        priskv_response *resp =
            (priskv_response *)(conn->rmem[PRISKV_TRANSPORT_MEM_RESP].buf + i * size);
        priskv_ucx_response_free(resp);
    }

    return 0;

error:
    priskv_ucx_free_ctrl_buffer(conn);
    return -ENOMEM;
}

static inline void priskv_ucx_free_ctrl_buffer(priskv_transport_conn *conn)
{
    for (int i = 0; i < PRISKV_TRANSPORT_MEM_MAX; i++) {
        priskv_transport_mem *rmem = &conn->rmem[i];

        priskv_ucx_mem_free(conn, rmem);
    }
}

static void priskv_ucx_close_client(priskv_transport_conn *client)
{
    priskv_log_notice(
        "UCX: <%s - %s> close. cid %d. Requests GET %ld, SET %ld, TEST %ld, DELETE %ld, Responses %ld\n",
        conn->local_addr, conn->peer_addr, client->cid, client->c.stats[PRISKV_COMMAND_GET].ops,
        client->c.stats[PRISKV_COMMAND_SET].ops, client->c.stats[PRISKV_COMMAND_TEST].ops,
        client->c.stats[PRISKV_COMMAND_DELETE].ops, client->c.resps);

    if ((client->worker) && (client->c.thread != NULL)) {
        priskv_thread_del_event_handler(client->c.thread, client->worker->efd);
        priskv_set_fd_handler(client->worker->efd, NULL, NULL, NULL); /* clear fd handler */
        client->c.thread = NULL;
    }

    priskv_ucx_request *req, *tmp;

    HASH_ITER(hh, client->inflight_reqs, req, tmp) {
        HASH_DEL(client->inflight_reqs, req);
        priskv_ucx_request_cancel(req);
    }

    priskv_ucx_free_ctrl_buffer(client);

    if (client->ep) {
        priskv_ucx_ep_destroy(client->ep);
        client->ep = NULL;
    }

    free(client);
}

static void priskv_ucx_get_clients(priskv_transport_conn *listener,
                                   priskv_transport_client **clients, int *nclients)
{
    priskv_transport_conn *client;
    *nclients = 0;

    pthread_spin_lock(&listener->lock);
    *clients = calloc(listener->s.nclients, sizeof(priskv_transport_client));
    list_for_each (&listener->s.head, client, c.node) {
        const char *peer_addr = client->peer_addr;
        memcpy((*clients)[*nclients].address, peer_addr, strlen(peer_addr) + 1);
        memcpy((*clients)[*nclients].stats, client->c.stats,
               PRISKV_COMMAND_MAX * sizeof(priskv_transport_stats));
        (*clients)[*nclients].resps = client->c.resps;
        (*clients)[*nclients].closing = client->c.closing;
        (*nclients)++;

        if (*nclients == listener->s.nclients) {
            break;
        }
    }
    pthread_spin_unlock(&listener->lock);
}

static priskv_transport_listener *priskv_ucx_get_listeners(int *nlisteners)
{
    priskv_transport_listener *listeners;

    *nlisteners = g_ucx_server.nlisteners;
    listeners = calloc(*nlisteners, sizeof(priskv_transport_listener));

    for (int i = 0; i < *nlisteners; i++) {
        const char *local_addr = g_ucx_server.listeners[i].listener->addr;
        memcpy(listeners[i].address, local_addr, strlen(local_addr) + 1);
        priskv_ucx_get_clients(&g_ucx_server.listeners[i], &listeners[i].clients,
                                &listeners[i].nclients);
    }

    return listeners;
}

void priskv_ucx_free_listeners(priskv_rdma_listener *listeners, int nlisteners)
{
    for (int i = 0; i < nlisteners; i++) {
        free(listeners[i].clients);
    }
    free(listeners);
}

static priskv_response *priskv_ucx_unused_response(priskv_transport_conn *conn)
{
    uint16_t resp_buf_size = sizeof(priskv_response);
    priskv_transport_mem *rmem = &conn->rmem[PRISKV_TRANSPORT_MEM_RESP];

    for (uint16_t i = 0; i < priskv_ucx_wr_size(conn); i++) {
        priskv_response *resp = (priskv_response *)(rmem->buf + i * resp_buf_size);
        if (resp->status == PRISKV_UCX_RESPONSE_FREE_STATUS) {
            priskv_log_debug("UCX: use response %d\n", i);
            resp->status = PRISKV_RESP_STATUS_OK;
            return resp;
        }
    }

    priskv_log_error("UCX: <%s - %s> inflight response exceeds %d\n", conn->local_addr,
                     conn->peer_addr, priskv_ucx_wr_size(conn));
    return NULL;
}

static void priskv_ucx_send_response_cb(ucs_status_t status, void *arg)
{
    priskv_response *resp = arg;

    if (status != UCS_OK) {
        priskv_log_error(
            "UCX: priskv_ucx_send_response_cb, status: %s, response: %p, request_id: %lu\n",
            ucs_status_string(status), resp, resp->request_id);
        priskv_transport_mark_client_closed(conn);
        return;
    }
    priskv_ucx_response_free(resp);
}

static int priskv_ucx_send_response(priskv_transport_conn *conn, uint64_t request_id,
                                    priskv_resp_status status, uint32_t length)
{
    priskv_transport_mem *rmem = &conn->rmem[PRISKV_TRANSPORT_MEM_RESP];
    priskv_response *resp;

    resp = priskv_ucx_unused_response(conn);
    if (!resp) {
        return -EPROTO;
    }

    assert(((uint8_t *)resp >= rmem->buf) && ((uint8_t *)resp < rmem->buf + rmem->buf_size));

    resp->request_id = request_id; /* be64 */
    resp->status = htobe16(status);
    resp->length = htobe32(length);

    ucs_status_ptr_t handle =
        priskv_ucx_ep_post_tag_send(conn->ep, resp, sizeof(priskv_response), PRISKV_PROTO_TAG_CTRL,
                                    priskv_ucx_send_response_cb, resp);
    if (UCS_PTR_IS_ERR(handle)) {
        ucs_status_t status = UCS_PTR_STATUS(handle);
        priskv_log_error("UCX: <%s - %s> priskv_ucx_ep_post_tag_send response failed: addr 0x%lx, "
                         "length 0x%x status %s\n",
                         conn->local_addr, conn->peer_addr, (uint64_t)resp, sizeof(priskv_response),
                         ucs_status_string(status));
        return -EIO;
    } else if (UCS_PTR_IS_PTR(handle)) {
        // still in progress
        HASH_ADD_PTR(conn->inflight_reqs, handle, (priskv_ucx_request *)handle);
    } else {
        // Operation completed immediately
    }

    conn->c.resps++;
    return 0;
}

static void priskv_ucx_rw_req_cb(ucs_status_t status, void *arg)
{
    struct timeval server_data_recv_time;

    priskv_transport_rw_work *work = arg;
    priskv_request *req = (priskv_request *)work->req;
    priskv_transport_conn *conn = work->conn;

    gettimeofday(&server_data_recv_time, NULL);
    req->runtime.server_data_recv_time = server_data_recv_time;

    if (priskv_transport_handle_rw(&priskv_transport_driver_ucx, conn, work)) {
        priskv_transport_mark_client_closed(conn);
    }
}

static int priskv_ucx_rw_req(priskv_transport_conn *conn, priskv_request *req, struct ibv_mr *mr,
                             uint8_t *val, uint32_t valuelen, bool set, void (*cb)(void *),
                             void *cbarg, bool defer_resp, priskv_transport_rw_work **work_out)
{
    priskv_transport_rw_work *work;
    uint32_t offset = 0;
    uint16_t nsgl = be16toh(req->nsgl);
    const char *cmdstr = set ? "READ" : "WRITE";

    if (work_out) {
        *work_out = NULL;
    }

    work = calloc(1, sizeof(priskv_transport_rw_work));
    if (!work) {
        priskv_log_error("UCX: failed to allocate memory for %s request\n", cmdstr);
        return -ENOMEM;
    }

    const char *local_addr = conn->local_addr;
    const char *peer_addr = conn->peer_addr;

    work->conn = conn;
    work->req = req;
    work->rkey = NULL;
    work->request_id = req->request_id; /* be64 */
    work->valuelen = valuelen;
    work->completed = 0;
    work->cb = cb;
    work->cbarg = cbarg;
    work->defer_resp = defer_resp;

    for (uint16_t i = 0; i < nsgl; i++) {
        priskv_keyed_sgl *sgl = &req->sgls[i];

        uint32_t sgl_length = be32toh(sgl->length);
        uint32_t sgl_offset = be32toh(sgl->offset);
        uint32_t runtime_offset = 0;

        work->rkey = priskv_ucx_rkey_create(conn->ep, sgl->packed_rkey);
        if (ucs_unlikely(!work->rkey)) {
            priskv_log_error("RDMA: <%s - %s> priskv_ucx_rkey_create failed: %m\n", local_addr,
                             peer_addr);
            free(work);
            return -EPROTO;
        }

        do {
            uint64_t local_addr = (uint64_t)val + offset + runtime_offset;
            uint32_t length = priskv_min_u32(sgl_length - runtime_offset, valuelen);
            length = priskv_min_u32(length, priskv_ucx_max_rw_size);

            ucs_status_ptr_t handle = NULL;
            if (set) {
                handle =
                    priskv_ucx_ep_post_put(conn->ep, local_addr, length, work->rkey,
                                           sgl_offset + runtime_offset, priskv_ucx_rw_req_cb, work);
            } else {
                handle =
                    priskv_ucx_ep_post_get(conn->ep, local_addr, length, work->rkey,
                                           sgl_offset + runtime_offset, priskv_ucx_rw_req_cb, work);
            }

            if (UCS_PTR_IS_ERR(handle)) {
                ucs_status_t status = UCS_PTR_STATUS(handle);
                priskv_log_error("UCX: <%s - %s> priskv_ucx_ep_post_put/get failed: addr 0x%lx, "
                                 "length 0x%x status %s\n",
                                 local_addr, peer_addr, local_addr, length,
                                 ucs_status_string(status));
                priskv_ucx_rkey_destroy(work->rkey);
                free(work);
                return -EIO;
            } else if (UCS_PTR_IS_PTR(handle)) {
                // still in progress
                HASH_ADD_PTR(conn->inflight_reqs, handle, (priskv_ucx_request *)handle);
            } else {
                // Operation completed immediately
            }

            priskv_log_debug(
                "UCX: %s [%d/%d]:[%d/%d], val %p, length 0x%x, packed rkey %s\n",
                cmdstr, i, nsgl, runtime_offset, sgl_length, val + offset + runtime_offset,
                length, sgl->packed_rkey);

            runtime_offset += length;
            work->nsgl++;
        } while (runtime_offset < priskv_min_u32(sgl_length, valuelen));

        offset += sgl_length;
        valuelen -= sgl_length;
    }

    if (work_out) {
        *work_out = work;
    }

    return 0;
}

priskv_transport_driver priskv_transport_driver_ucx = {
    .name = "ucx",
    .init = priskv_ucx_init,
    .listen = priskv_ucx_listen,
    .get_fd = priskv_ucx_get_fd,
    .get_kv = priskv_ucx_get_kv,
    .get_listeners = priskv_ucx_get_listeners,
    .free_listeners = priskv_ucx_free_listeners,
    .send_response = priskv_ucx_send_response,
    .rw_req = priskv_ucx_rw_req,
    .recv_req = priskv_ucx_recv_req,
    .mem_new = priskv_ucx_mem_new,
    .mem_free = priskv_ucx_mem_free,
    .close_client = priskv_ucx_close_client,
};
