#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <signal.h>
#include <setjmp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/un.h>
#include "sockrpc/sockrpc.h"

/* ============================================================
 * Boundary & Edge-Case Test Suite for SockRPC
 *
 * Covers:
 *   - NULL / empty / malformed inputs
 *   - Oversized payloads (near MAX_PAYLOAD_SIZE)
 *   - Long method names and socket paths
 *   - Unknown method names
 *   - Handlers returning NULL
 *   - Max method registration (MAX_METHODS = 100)
 *   - Empty JSON objects and arrays
 *   - Rapid connect/disconnect cycles
 *   - Server destroy while clients are connected
 *   - Client destroy during active async calls
 *   - Concurrent rapid method re-registration
 * ============================================================ */

#define TEST_SOCK_BASE "/tmp/boundary_test"

static int test_pass = 0;
static int test_fail = 0;
static volatile sig_atomic_t test_timed_out = 0;

#define TEST_TIMEOUT_SECS 5

static jmp_buf timeout_jmp;

static void timeout_handler(int sig)
{
    (void)sig;
    test_timed_out = 1;
    longjmp(timeout_jmp, 1);
}

#define RUN_TEST(fn)                                                        \
    do {                                                                    \
        printf("  Running %-55s ", #fn);                                    \
        fflush(stdout);                                                     \
        test_timed_out = 0;                                                 \
        signal(SIGALRM, timeout_handler);                                   \
        alarm(TEST_TIMEOUT_SECS);                                           \
        if (setjmp(timeout_jmp) == 0) {                                     \
            if (fn()) {                                                     \
                alarm(0);                                                   \
                printf("[PASS]\n");                                         \
                test_pass++;                                                \
            } else {                                                        \
                alarm(0);                                                   \
                printf("[FAIL]\n");                                         \
                test_fail++;                                                \
            }                                                               \
        } else {                                                            \
            alarm(0);                                                       \
            printf("[TIMEOUT]\n");                                          \
            test_fail++;                                                    \
        }                                                                   \
    } while (0)

/* Helper: wait until server socket is ready */
static int wait_for_server(const char *path, int max_retries)
{
    for (int i = 0; i < max_retries; i++) {
        struct sockaddr_un addr = {.sun_family = AF_UNIX};
        strncpy(addr.sun_path, path, sizeof(addr.sun_path) - 1);
        int fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd < 0) {
            usleep(50000);
            continue;
        }
        int rc = connect(fd, (struct sockaddr *)&addr, sizeof(addr));
        close(fd);
        if (rc == 0)
            return 1;
        usleep(50000);
    }
    return 0;
}

/* ============================================================
 * Handler definitions for boundary tests
 * ============================================================ */

/* Handler that returns NULL (simulates error).
 * Note: params is part of the server's request tree and will be freed
 * by the server after the handler returns. Handlers should NOT call
 * cJSON_Delete(params) to avoid double-free. */
static cJSON *handler_returns_null(cJSON *params)
{
    (void)params;
    return NULL;
}

/* Handler that safely handles NULL params */
static cJSON *handler_safe_null(cJSON *params)
{
    (void)params;
    return cJSON_CreateObject();
}

/* Handler that returns empty object */
static cJSON *handler_empty_object(cJSON *params)
{
    (void)params;
    return cJSON_CreateObject();
}

/* Handler that returns empty array */
static cJSON *handler_empty_array(cJSON *params)
{
    (void)params;
    return cJSON_CreateArray();
}

/* Handler that echoes back params */
static cJSON *handler_echo(cJSON *params)
{
    return cJSON_Duplicate(params, 1);
}

/* Handler that counts calls (thread-safe via mutex) */
static pthread_mutex_t counter_mutex = PTHREAD_MUTEX_INITIALIZER;
static int call_counter = 0;

static cJSON *handler_counter(cJSON *params)
{
    (void)params;
    pthread_mutex_lock(&counter_mutex);
    call_counter++;
    int val = call_counter;
    pthread_mutex_unlock(&counter_mutex);
    return cJSON_CreateNumber(val);
}

/* Handler for very large responses */
static cJSON *handler_large_response(cJSON *params)
{
    int size = 4096;
    if (params && cJSON_IsNumber(params)) {
        size = params->valueint;
        if (size < 0)
            size = 4096;
    }
    cJSON *result = cJSON_CreateObject();
    char *buf = malloc(size + 1);
    if (!buf) {
        cJSON_Delete(result);
        return NULL;
    }
    memset(buf, 'X', size);
    buf[size] = '\0';
    cJSON_AddStringToObject(result, "data", buf);
    free(buf);
    return result;
}

/* ============================================================
 * Individual test functions — return 1 on pass, 0 on fail
 * ============================================================ */

/* 1. NULL params sent to handler that expects params */
static int test_null_params(void)
{
    unlink(TEST_SOCK_BASE "_null.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_null.sock");
    sockrpc_server_register(server, "safe_null", handler_safe_null);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_null.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_null.sock");
    cJSON *result = sockrpc_client_call_sync(client, "safe_null", NULL);
    int pass = (result != NULL && cJSON_IsObject(result) && cJSON_GetArraySize(result) == 0);
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 2. Empty JSON object params */
static int test_empty_object_params(void)
{
    unlink(TEST_SOCK_BASE "_emptyobj.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_emptyobj.sock");
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_emptyobj.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_emptyobj.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON *result = sockrpc_client_call_sync(client, "echo", params);
    int pass = (result != NULL && cJSON_IsObject(result));
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 3. Empty JSON array params */
static int test_empty_array_params(void)
{
    unlink(TEST_SOCK_BASE "_emptyarr.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_emptyarr.sock");
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_emptyarr.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_emptyarr.sock");
    cJSON *params = cJSON_CreateArray();
    cJSON *result = sockrpc_client_call_sync(client, "echo", params);
    int pass = (result != NULL && cJSON_IsArray(result));
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 4. Unknown method name — server sends no response, client blocks */
/* We verify it by running in a thread with a timeout */
/* Thread call context with timeout */
struct thread_call_ctx {
    sockrpc_client *client;
    const char *method;
    cJSON *params;
    volatile cJSON *result;
    volatile int done;
};

static void *thread_call_fn(void *arg)
{
    struct thread_call_ctx *ctx = (struct thread_call_ctx *)arg;
    ctx->result = sockrpc_client_call_sync(ctx->client, ctx->method, ctx->params);
    __sync_synchronize(); /* Memory barrier before setting done */
    ctx->done = 1;
    return NULL;
}

/* Helper: run a client call in a thread with timeout.
 * If the call doesn't complete within timeout_ms, closes the client's socket fd
 * (accessed via struct layout knowledge from client.c: fd is the first field)
 * to unblock the thread's read, then waits for completion.
 * Returns 1 if call completed with NULL result, 0 otherwise. */
static int test_call_expects_null(sockrpc_client *client, const char *method,
                                  cJSON *params, int timeout_ms)
{
    struct thread_call_ctx ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.client = client;
    ctx.method = method;
    ctx.params = params;
    ctx.result = NULL;
    ctx.done = 0;

    pthread_t tid;
    pthread_create(&tid, NULL, thread_call_fn, &ctx);

    int waited = 0;
    while (!ctx.done && waited < timeout_ms) {
        usleep(10000);
        waited += 10;
    }

    if (!ctx.done) {
        /* Call didn't complete — close client's socket fd to unblock the
         * thread's read(). The fd is the first field in sockrpc_client
         * (see client.c struct layout). */
        int fd = *(int *)client;
        shutdown(fd, SHUT_RDWR);
    }
    pthread_join(tid, NULL);

    return ctx.done && (ctx.result == NULL);
}

static int test_unknown_method(void)
{
    unlink(TEST_SOCK_BASE "_unknown.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_unknown.sock");
    sockrpc_server_register(server, "known", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_unknown.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_unknown.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON_AddStringToObject(params, "key", "value");
    int pass = test_call_expects_null(client, "nonexistent_method", params, 2000);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 5. Empty method name — same blocking issue */
static int test_empty_method_name(void)
{
    unlink(TEST_SOCK_BASE "_emptymethod.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_emptymethod.sock");
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_emptymethod.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_emptymethod.sock");
    cJSON *params = cJSON_CreateObject();
    int pass = test_call_expects_null(client, "", params, 2000);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 6. Handler returning NULL (error condition) — blocking issue */
static int test_handler_returns_null(void)
{
    unlink(TEST_SOCK_BASE "_nullhandler.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_nullhandler.sock");
    sockrpc_server_register(server, "fail", handler_returns_null);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_nullhandler.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_nullhandler.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON_AddNumberToObject(params, "x", 42);
    int pass = test_call_expects_null(client, "fail", params, 2000);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 7. Handler returning empty object */
static int test_handler_empty_object(void)
{
    unlink(TEST_SOCK_BASE "_emptyobj_resp.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_emptyobj_resp.sock");
    sockrpc_server_register(server, "empty_obj", handler_empty_object);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_emptyobj_resp.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_emptyobj_resp.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON *result = sockrpc_client_call_sync(client, "empty_obj", params);
    int pass = (result != NULL && cJSON_IsObject(result) && cJSON_GetArraySize(result) == 0);
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 8. Handler returning empty array */
static int test_handler_empty_array(void)
{
    unlink(TEST_SOCK_BASE "_emptyarr_resp.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_emptyarr_resp.sock");
    sockrpc_server_register(server, "empty_arr", handler_empty_array);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_emptyarr_resp.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_emptyarr_resp.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON *result = sockrpc_client_call_sync(client, "empty_arr", params);
    int pass = (result != NULL && cJSON_IsArray(result) && cJSON_GetArraySize(result) == 0);
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 9. Large payload (500 KB response) */
static int test_large_payload(void)
{
    unlink(TEST_SOCK_BASE "_large.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_large.sock");
    sockrpc_server_register(server, "large", handler_large_response);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_large.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_large.sock");
    cJSON *params = cJSON_CreateNumber(500000);
    cJSON *result = sockrpc_client_call_sync(client, "large", params);
    int pass = (result != NULL && cJSON_IsObject(result));
    if (result) {
        cJSON *data = cJSON_GetObjectItem(result, "data");
        if (data && cJSON_IsString(data)) {
            size_t len = strlen(data->valuestring);
            pass = pass && (len >= 500000);
        }
    }
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 10. Very long method name */
static int test_long_method_name(void)
{
    unlink(TEST_SOCK_BASE "_longmethod.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_longmethod.sock");

    char long_name[512];
    memset(long_name, 'A', 500);
    long_name[500] = '\0';

    sockrpc_server_register(server, long_name, handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_longmethod.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_longmethod.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON_AddStringToObject(params, "test", "long_method_name");
    cJSON *result = sockrpc_client_call_sync(client, long_name, params);
    int pass = (result != NULL && cJSON_IsObject(result));
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 11. Max method registration (MAX_METHODS = 100) */
static int test_max_methods(void)
{
    unlink(TEST_SOCK_BASE "_maxmethods.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_maxmethods.sock");

    char name[64];
    for (int i = 0; i < 100; i++) {
        snprintf(name, sizeof(name), "method_%d", i);
        sockrpc_server_register(server, name, handler_counter);
    }

    /* Attempt to register one more (should silently fail) */
    sockrpc_server_register(server, "method_101", handler_counter);

    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_maxmethods.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_maxmethods.sock");

    /* Call method_99 (last valid one) */
    cJSON *params = cJSON_CreateObject();
    cJSON *result = sockrpc_client_call_sync(client, "method_99", params);
    int pass = (result != NULL && cJSON_IsNumber(result));

    /* Call method_101 (should not exist — will block) */
    if (result)
        cJSON_Delete(result);
    params = cJSON_CreateObject();
    pass = pass && test_call_expects_null(client, "method_101", params, 2000);

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 12. Rapid connect/disconnect cycles */
static int test_rapid_connect_disconnect(void)
{
    unlink(TEST_SOCK_BASE "_rapid.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_rapid.sock");
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_rapid.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    int pass = 1;
    const int cycles = 50;
    for (int i = 0; i < cycles; i++) {
        sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_rapid.sock");
        if (!client) {
            pass = 0;
            break;
        }

        cJSON *params = cJSON_CreateObject();
        cJSON_AddNumberToObject(params, "cycle", i);
        cJSON *result = sockrpc_client_call_sync(client, "echo", params);
        if (!result) {
            pass = 0;
        }
        if (result)
            cJSON_Delete(result);
        sockrpc_client_destroy(client);
    }

    sockrpc_server_destroy(server);
    return pass;
}

/* 13. Server destroy while clients are connected */
static int test_server_destroy_with_connected_clients(void)
{
    unlink(TEST_SOCK_BASE "_destroy.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_destroy.sock");
    sockrpc_server_register(server, "counter", handler_counter);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_destroy.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_destroy.sock");
    int pass = (client != NULL);

    if (client) {
        cJSON *params = cJSON_CreateObject();
        cJSON *result = sockrpc_client_call_sync(client, "counter", params);
        pass = pass && (result != NULL);
        if (result)
            cJSON_Delete(result);
    }

    sockrpc_server_destroy(server);

    /* Subsequent client calls should fail — server gone, write to broken pipe */
    if (client) {
        cJSON *params = cJSON_CreateObject();
        pass = pass && test_call_expects_null(client, "counter", params, 2000);
        sockrpc_client_destroy(client);
    }

    return pass;
}

/* 14. Async call with NULL callback */
static int test_async_null_callback(void)
{
    unlink(TEST_SOCK_BASE "_asynull.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_asynull.sock");
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_asynull.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_asynull.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON_AddStringToObject(params, "test", "null_callback");
    sockrpc_client_call_async(client, "echo", params, NULL);
    usleep(200000);

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return 1;
}

/* 15. Multiple concurrent async calls from single client */
static int test_concurrent_async_calls(void)
{
    unlink(TEST_SOCK_BASE "_concasync.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_concasync.sock");
    sockrpc_server_register(server, "counter", handler_counter);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_concasync.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_concasync.sock");
    const int num_calls = 20;

    for (int i = 0; i < num_calls; i++) {
        cJSON *params = cJSON_CreateObject();
        cJSON_AddNumberToObject(params, "call_id", i);
        sockrpc_client_call_async(client, "counter", params, NULL);
    }

    /* Wait for async calls to be processed — they serialize on the client mutex
     * and each requires a full round-trip through the server */
    usleep(2000000);

    call_counter = 0; /* Reset for deterministic check */

    cJSON *params = cJSON_CreateObject();
    cJSON *result = sockrpc_client_call_sync(client, "counter", params);
    int pass = (result != NULL && cJSON_IsNumber(result) && result->valueint >= 1);
    if (result)
        cJSON_Delete(result);

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 16. NULL server / client edge cases */
static int test_null_server_client(void)
{
    /* Server register and destroy silently return with NULL input */
    sockrpc_server_register(NULL, "method", handler_echo);
    sockrpc_server_destroy(NULL);

    /* Note: sockrpc_server_start(NULL) is NOT safe — it dereferences
     * server->server_fd immediately without a NULL check. */

    return 1;
}

/* 17. Registering NULL handler — "bad" method never registered, will block */
static int test_register_null_handler(void)
{
    unlink(TEST_SOCK_BASE "_nullhandler2.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_nullhandler2.sock");
    sockrpc_server_register(server, "bad", NULL);
    sockrpc_server_register(server, NULL, handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_nullhandler2.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_nullhandler2.sock");
    cJSON *params = cJSON_CreateObject();
    int pass = test_call_expects_null(client, "bad", params, 2000);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 18. Re-registering a method (replace handler) */
static int test_reregister_method(void)
{
    unlink(TEST_SOCK_BASE "_rereg.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_rereg.sock");
    sockrpc_server_register(server, "test", handler_returns_null);
    sockrpc_server_register(server, "test", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_rereg.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_rereg.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON_AddStringToObject(params, "replaced", "yes");
    cJSON *result = sockrpc_client_call_sync(client, "test", params);
    int pass = (result != NULL && cJSON_IsObject(result));
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 19. Multiple servers on different sockets */
static int test_multiple_servers(void)
{
    unlink(TEST_SOCK_BASE "_s1.sock");
    unlink(TEST_SOCK_BASE "_s2.sock");

    sockrpc_server *server1 = sockrpc_server_create(TEST_SOCK_BASE "_s1.sock");
    sockrpc_server *server2 = sockrpc_server_create(TEST_SOCK_BASE "_s2.sock");

    sockrpc_server_register(server1, "echo", handler_echo);
    sockrpc_server_register(server2, "empty", handler_empty_object);

    sockrpc_server_start(server1);
    sockrpc_server_start(server2);

    if (!wait_for_server(TEST_SOCK_BASE "_s1.sock", 20) ||
        !wait_for_server(TEST_SOCK_BASE "_s2.sock", 20)) {
        sockrpc_server_destroy(server1);
        sockrpc_server_destroy(server2);
        return 0;
    }

    sockrpc_client *client1 = sockrpc_client_create(TEST_SOCK_BASE "_s1.sock");
    sockrpc_client *client2 = sockrpc_client_create(TEST_SOCK_BASE "_s2.sock");

    int pass = 1;

    cJSON *params = cJSON_CreateObject();
    cJSON_AddStringToObject(params, "server", "1");
    cJSON *result = sockrpc_client_call_sync(client1, "echo", params);
    pass = pass && (result != NULL);
    if (result)
        cJSON_Delete(result);

    params = cJSON_CreateObject();
    cJSON_AddStringToObject(params, "server", "2");
    result = sockrpc_client_call_sync(client2, "empty", params);
    pass = pass && (result != NULL && cJSON_IsObject(result));
    if (result)
        cJSON_Delete(result);

    sockrpc_client_destroy(client1);
    sockrpc_client_destroy(client2);
    sockrpc_server_destroy(server1);
    sockrpc_server_destroy(server2);
    return pass;
}

/* 20. Async call then immediate client destroy */
static int test_async_then_destroy(void)
{
    unlink(TEST_SOCK_BASE "_asyncdestroy.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_asyncdestroy.sock");
    call_counter = 0;
    sockrpc_server_register(server, "counter", handler_counter);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_asyncdestroy.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_asyncdestroy.sock");
    cJSON *params = cJSON_CreateObject();
    cJSON_AddNumberToObject(params, "id", 1);
    sockrpc_client_call_async(client, "counter", params, NULL);
    sockrpc_client_destroy(client);

    usleep(300000);

    client = sockrpc_client_create(TEST_SOCK_BASE "_asyncdestroy.sock");
    params = cJSON_CreateObject();
    cJSON *result = sockrpc_client_call_sync(client, "counter", params);
    int pass = (result != NULL && cJSON_IsNumber(result));
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 21. Deeply nested JSON */
static int test_deeply_nested_json(void)
{
    unlink(TEST_SOCK_BASE "_deep.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_deep.sock");
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_deep.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_deep.sock");

    cJSON *root = cJSON_CreateObject();
    cJSON *current = root;
    for (int i = 0; i < 50; i++) {
        cJSON *inner = cJSON_CreateObject();
        cJSON_AddItemToObject(current, "level", inner);
        current = inner;
    }
    cJSON_AddNumberToObject(current, "depth", 50);

    cJSON *result = sockrpc_client_call_sync(client, "echo", root);
    int pass = (result != NULL && cJSON_IsObject(result));
    if (result)
        cJSON_Delete(result);
    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 22. Special characters in method name */
static int test_special_chars_method_name(void)
{
    unlink(TEST_SOCK_BASE "_special.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_special.sock");

    sockrpc_server_register(server, "my.method-v2", handler_echo);
    sockrpc_server_register(server, "method_with_underscores", handler_echo);
    sockrpc_server_register(server, "MethodWithCaps", handler_echo);

    sockrpc_server_start(server);
    if (!wait_for_server(TEST_SOCK_BASE "_special.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_special.sock");
    int pass = 1;

    const char *methods[] = {"my.method-v2", "method_with_underscores", "MethodWithCaps"};
    for (int i = 0; i < 3; i++) {
        cJSON *params = cJSON_CreateObject();
        cJSON_AddStringToObject(params, "method", methods[i]);
        cJSON *result = sockrpc_client_call_sync(client, methods[i], params);
        pass = pass && (result != NULL);
        if (result)
            cJSON_Delete(result);
    }

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 23. Concurrent registrations from multiple threads */
struct reg_thread_data {
    sockrpc_server *server;
    int start_id;
    int count;
};

static void *register_thread(void *arg)
{
    struct reg_thread_data *data = (struct reg_thread_data *)arg;
    char name[64];
    for (int i = 0; i < data->count; i++) {
        snprintf(name, sizeof(name), "concurrent_%d_%d", data->start_id, i);
        sockrpc_server_register(data->server, name, handler_counter);
    }
    return NULL;
}

static int test_concurrent_registrations(void)
{
    unlink(TEST_SOCK_BASE "_concreg.sock");
    sockrpc_server *server = sockrpc_server_create(TEST_SOCK_BASE "_concreg.sock");

    sockrpc_server_register(server, "counter", handler_counter);

    pthread_t threads[4];
    struct reg_thread_data tdata[4];
    for (int i = 0; i < 4; i++) {
        tdata[i].server = server;
        tdata[i].start_id = i;
        tdata[i].count = 20;
        pthread_create(&threads[i], NULL, register_thread, &tdata[i]);
    }

    sockrpc_server_start(server);

    for (int i = 0; i < 4; i++) {
        pthread_join(threads[i], NULL);
    }

    if (!wait_for_server(TEST_SOCK_BASE "_concreg.sock", 20)) {
        sockrpc_server_destroy(server);
        return 0;
    }

    sockrpc_client *client = sockrpc_client_create(TEST_SOCK_BASE "_concreg.sock");
    int pass = 1;

    const char *test_methods[] = {"concurrent_0_5", "concurrent_1_10", "concurrent_2_15", "concurrent_3_19"};
    for (int i = 0; i < 4; i++) {
        cJSON *params = cJSON_CreateObject();
        cJSON *result = sockrpc_client_call_sync(client, test_methods[i], params);
        pass = pass && (result != NULL && cJSON_IsNumber(result));
        if (result)
            cJSON_Delete(result);
    }

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
    return pass;
}

/* 24. Very long socket path (near sun_path limit) */
static int test_long_socket_path(void)
{
    char long_path[120];
    memset(long_path, 0, sizeof(long_path));
    const char *prefix = "/tmp/bt_";
    size_t prefix_len = strlen(prefix);
    size_t fill_len = sizeof(((struct sockaddr_un *)0)->sun_path) - 1 - prefix_len;
    memset(long_path, 'x', prefix_len);
    memcpy(long_path, prefix, prefix_len);
    memset(long_path + prefix_len, 'x', fill_len);
    long_path[prefix_len + fill_len] = '\0';

    unlink(long_path);
    sockrpc_server *server = sockrpc_server_create(long_path);
    if (!server) {
        return 1;
    }
    sockrpc_server_register(server, "echo", handler_echo);
    sockrpc_server_start(server);

    int started = wait_for_server(long_path, 10);
    if (!started) {
        sockrpc_server_destroy(server);
        return 1;
    }

    sockrpc_client *client = sockrpc_client_create(long_path);
    int pass = (client != NULL);
    if (client) {
        cJSON *params = cJSON_CreateObject();
        cJSON *result = sockrpc_client_call_sync(client, "echo", params);
        pass = pass && (result != NULL);
        if (result)
            cJSON_Delete(result);
        sockrpc_client_destroy(client);
    }
    sockrpc_server_destroy(server);
    return pass;
}

/* ============================================================
 * Main
 * ============================================================ */
int main(void)
{
    signal(SIGPIPE, SIG_IGN);

    printf("=== SockRPC Boundary & Edge-Case Test Suite ===\n\n");

    RUN_TEST(test_null_params);
    RUN_TEST(test_empty_object_params);
    RUN_TEST(test_empty_array_params);
    RUN_TEST(test_unknown_method);
    RUN_TEST(test_empty_method_name);
    RUN_TEST(test_handler_returns_null);
    RUN_TEST(test_handler_empty_object);
    RUN_TEST(test_handler_empty_array);
    RUN_TEST(test_large_payload);
    RUN_TEST(test_long_method_name);
    RUN_TEST(test_max_methods);
    RUN_TEST(test_rapid_connect_disconnect);
    RUN_TEST(test_server_destroy_with_connected_clients);
    RUN_TEST(test_async_null_callback);
    RUN_TEST(test_concurrent_async_calls);
    RUN_TEST(test_null_server_client);
    RUN_TEST(test_register_null_handler);
    RUN_TEST(test_reregister_method);
    RUN_TEST(test_multiple_servers);
    RUN_TEST(test_async_then_destroy);
    RUN_TEST(test_deeply_nested_json);
    RUN_TEST(test_special_chars_method_name);
    RUN_TEST(test_concurrent_registrations);
    RUN_TEST(test_long_socket_path);

    printf("\n=== Results: %d passed, %d failed out of %d tests ===\n", test_pass, test_fail,
           test_pass + test_fail);

    return (test_fail == 0) ? 0 : 1;
}
