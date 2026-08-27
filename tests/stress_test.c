#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <signal.h>
#include <pthread.h>
#include <time.h>
#include <ctype.h>
#include <stdbool.h>
#include <stdint.h>
#include <errno.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <arpa/inet.h>
#include "sockrpc/sockrpc.h"

#define MAX_PAYLOAD_SIZE (16 * 1024 * 1024)

#define NUM_CLIENTS 5
#define OPERATIONS_PER_CLIENT 20
#define ARRAY_SIZE 20
#define STRING_SIZE 128
#define MATRIX_SIZE 3

// Timeout for the entire stress test (in seconds)
#define TEST_TIMEOUT 30

// Thread-safe context
typedef struct
{
    sockrpc_client *client;
    int client_id;
    pthread_mutex_t mutex;
    int success_count;
    int error_count;
    int pending_async;
} client_context;

// Global test variables
static sig_atomic_t running = 1;
static client_context *g_contexts[NUM_CLIENTS];
static pthread_mutex_t g_contexts_mutex = PTHREAD_MUTEX_INITIALIZER;

// Signal handler to stop test gracefully
static void handle_timeout(int sig)
{
    (void)sig;
    printf("\nTest timeout reached, stopping gracefully...\n");
    running = 0;
}

// Complex handlers
static cJSON *array_sort_handler(cJSON *params)
{
    int size = cJSON_GetArraySize(params);
    int *numbers = malloc(size * sizeof(int));

    // Extract numbers
    for (int i = 0; i < size; i++)
    {
        numbers[i] = cJSON_GetArrayItem(params, i)->valueint;
    }

    // Sort
    for (int i = 0; i < size; i++)
    {
        for (int j = i + 1; j < size; j++)
        {
            if (numbers[i] > numbers[j])
            {
                int temp = numbers[i];
                numbers[i] = numbers[j];
                numbers[j] = temp;
            }
        }
    }

    // Create result array
    cJSON *result = cJSON_CreateArray();
    for (int i = 0; i < size; i++)
    {
        cJSON_AddItemToArray(result, cJSON_CreateNumber(numbers[i]));
    }

    free(numbers);
    return result;
}

static cJSON *string_process_handler(cJSON *params)
{
    const char *input = cJSON_GetObjectItem(params, "text")->valuestring;
    char *processed = strdup(input);
    int len = strlen(processed);

    // Reverse
    for (int i = 0; i < len / 2; i++)
    {
        char temp = processed[i];
        processed[i] = processed[len - 1 - i];
        processed[len - 1 - i] = temp;
    }

    // To upper
    for (int i = 0; i < len; i++)
    {
        processed[i] = toupper(processed[i]);
    }

    cJSON *result = cJSON_CreateString(processed);
    free(processed);
    return result;
}

static cJSON *matrix_multiply_handler(cJSON *params)
{
    cJSON *matrix1 = cJSON_GetObjectItem(params, "matrix1");
    cJSON *matrix2 = cJSON_GetObjectItem(params, "matrix2");

    // Validate matrices
    if (!matrix1 || !matrix2 ||
        !cJSON_IsArray(matrix1) || !cJSON_IsArray(matrix2) ||
        cJSON_GetArraySize(matrix1) == 0 || cJSON_GetArraySize(matrix2) == 0)
    {
        // Return empty array for invalid input
        return cJSON_CreateArray();
    }

    int size = cJSON_GetArraySize(matrix1);
    if (size != cJSON_GetArraySize(matrix2))
    {
        return cJSON_CreateArray();
    }

    // Create result matrix
    cJSON *result = cJSON_CreateArray();
    for (int i = 0; i < size; i++)
    {
        cJSON *row1 = cJSON_GetArrayItem(matrix1, i);
        if (!row1 || !cJSON_IsArray(row1) || cJSON_GetArraySize(row1) != size)
        {
            cJSON_Delete(result);
            return cJSON_CreateArray();
        }

        cJSON *row = cJSON_CreateArray();
        for (int j = 0; j < size; j++)
        {
            int sum = 0;
            for (int k = 0; k < size; k++)
            {
                cJSON *row2 = cJSON_GetArrayItem(matrix2, k);
                if (!row2 || !cJSON_IsArray(row2) || cJSON_GetArraySize(row2) != size)
                {
                    cJSON_Delete(result);
                    return cJSON_CreateArray();
                }

                int a = cJSON_GetArrayItem(row1, k)->valueint;
                int b = cJSON_GetArrayItem(row2, j)->valueint;
                sum += a * b;
            }
            cJSON_AddItemToArray(row, cJSON_CreateNumber(sum));
        }
        cJSON_AddItemToArray(result, row);
    }

    return result;
}

// Async callback
static void async_callback(cJSON *result)
{
    client_context *found_ctx = NULL;

    pthread_mutex_lock(&g_contexts_mutex);
    for (int i = 0; i < NUM_CLIENTS; i++)
    {
        if (g_contexts[i])
        {
            found_ctx = g_contexts[i];
            break;
        }
    }
    pthread_mutex_unlock(&g_contexts_mutex);

    if (found_ctx)
    {
        pthread_mutex_lock(&found_ctx->mutex);
        if (result)
            found_ctx->success_count++;
        else
            found_ctx->error_count++;
        found_ctx->pending_async--;
        pthread_mutex_unlock(&found_ctx->mutex);
    }

    if (result)
    {
        cJSON_Delete(result);
    }
}

// Client thread function
static void *client_thread(void *arg)
{
    client_context *ctx = (client_context *)arg;

    for (int i = 0; i < OPERATIONS_PER_CLIENT && running; i++)
    {
        int op = rand() % 3;

        switch (op)
        {
            // In stress_test.c - client_thread function
        case 0:
        { // Array sort
            cJSON *params = cJSON_CreateArray();
            for (int j = 0; j < ARRAY_SIZE; j++)
            {
                cJSON_AddItemToArray(params, cJSON_CreateNumber(rand()));
            }

            if (rand() % 2)
            {
                cJSON *result = sockrpc_client_call_sync(ctx->client, "sort", params);
                // params now owned by call_sync
                if (result)
                {
                    pthread_mutex_lock(&ctx->mutex);
                    ctx->success_count++;
                    pthread_mutex_unlock(&ctx->mutex);
                    cJSON_Delete(result);
                }
                else
                {
                    pthread_mutex_lock(&ctx->mutex);
                    ctx->error_count++;
                    pthread_mutex_unlock(&ctx->mutex);
                }
            }
            else
            {
                pthread_mutex_lock(&ctx->mutex);
                ctx->pending_async++;
                pthread_mutex_unlock(&ctx->mutex);
                sockrpc_client_call_async(ctx->client, "sort", params, async_callback);
                // params now owned by async call
            }
            break;
        }

        case 1:
        { // String processing
            cJSON *params = cJSON_CreateObject();
            char *random_string = malloc(STRING_SIZE);
            for (int j = 0; j < STRING_SIZE - 1; j++)
            {
                random_string[j] = 'a' + (rand() % 26);
            }
            random_string[STRING_SIZE - 1] = '\0';
            cJSON_AddStringToObject(params, "text", random_string);
            free(random_string);

            if (rand() % 2)
            {
                cJSON *result = sockrpc_client_call_sync(ctx->client, "process", params);
                // params now owned by call_sync
                if (result)
                {
                    pthread_mutex_lock(&ctx->mutex);
                    ctx->success_count++;
                    pthread_mutex_unlock(&ctx->mutex);
                    cJSON_Delete(result);
                }
                else
                {
                    pthread_mutex_lock(&ctx->mutex);
                    ctx->error_count++;
                    pthread_mutex_unlock(&ctx->mutex);
                }
            }
            else
            {
                pthread_mutex_lock(&ctx->mutex);
                ctx->pending_async++;
                pthread_mutex_unlock(&ctx->mutex);
                sockrpc_client_call_async(ctx->client, "process", params, async_callback);
                // params now owned by async call
            }
            break;
        }

        case 2:
        { // Matrix multiplication
            cJSON *params = cJSON_CreateObject();
            if (!params)
            {
                pthread_mutex_lock(&ctx->mutex);
                ctx->error_count++;
                pthread_mutex_unlock(&ctx->mutex);
                break;
            }

            cJSON *matrix1 = cJSON_CreateArray();
            cJSON *matrix2 = cJSON_CreateArray();
            if (!matrix1 || !matrix2)
            {
                cJSON_Delete(params);
                cJSON_Delete(matrix1); // Safe to call with NULL
                cJSON_Delete(matrix2); // Safe to call with NULL
                pthread_mutex_lock(&ctx->mutex);
                ctx->error_count++;
                pthread_mutex_unlock(&ctx->mutex);
                break;
            }

            // Create MATRIX_SIZE x MATRIX_SIZE matrices
            bool failed = false;
            for (int j = 0; j < MATRIX_SIZE && !failed; j++)
            {
                cJSON *row1 = cJSON_CreateArray();
                cJSON *row2 = cJSON_CreateArray();
                if (!row1 || !row2)
                {
                    failed = true;
                    cJSON_Delete(row1); // Safe to call with NULL
                    cJSON_Delete(row2); // Safe to call with NULL
                    break;
                }

                for (int k = 0; k < MATRIX_SIZE && !failed; k++)
                {
                    cJSON *num1 = cJSON_CreateNumber(rand() % 10);
                    cJSON *num2 = cJSON_CreateNumber(rand() % 10);
                    if (!num1 || !num2)
                    {
                        failed = true;
                        cJSON_Delete(num1); // Safe to call with NULL
                        cJSON_Delete(num2); // Safe to call with NULL
                        break;
                    }
                    cJSON_AddItemToArray(row1, num1);
                    cJSON_AddItemToArray(row2, num2);
                }

                if (!failed)
                {
                    cJSON_AddItemToArray(matrix1, row1);
                    cJSON_AddItemToArray(matrix2, row2);
                }
                else
                {
                    cJSON_Delete(row1);
                    cJSON_Delete(row2);
                }
            }

            if (failed)
            {
                cJSON_Delete(matrix1);
                cJSON_Delete(matrix2);
                cJSON_Delete(params);
                pthread_mutex_lock(&ctx->mutex);
                ctx->error_count++;
                pthread_mutex_unlock(&ctx->mutex);
                break;
            }

            cJSON_AddItemToObject(params, "matrix1", matrix1);
            cJSON_AddItemToObject(params, "matrix2", matrix2);

            if (rand() % 2)
            {
                cJSON *result = sockrpc_client_call_sync(ctx->client, "multiply", params);
                // params now owned by call_sync
                if (result)
                {
                    pthread_mutex_lock(&ctx->mutex);
                    ctx->success_count++;
                    pthread_mutex_unlock(&ctx->mutex);
                    cJSON_Delete(result);
                }
                else
                {
                    pthread_mutex_lock(&ctx->mutex);
                    ctx->error_count++;
                    pthread_mutex_unlock(&ctx->mutex);
                }
            }
            else
            {
                pthread_mutex_lock(&ctx->mutex);
                ctx->pending_async++;
                pthread_mutex_unlock(&ctx->mutex);
                sockrpc_client_call_async(ctx->client, "multiply", params, async_callback);
                // params ownership transferred to async call
            }
            break;
        }
        }

        usleep(5000 + (rand() % 10000));
    }

    // Wait for pending async operations with timeout
    int timeout_ms = 5000; // 5 second timeout
    int sleep_interval_ms = 10;
    int iterations = timeout_ms / sleep_interval_ms;

    for (int i = 0; i < iterations; i++)
    {
        pthread_mutex_lock(&ctx->mutex);
        int pending = ctx->pending_async;
        pthread_mutex_unlock(&ctx->mutex);

        if (pending == 0)
            break;

        usleep(sleep_interval_ms * 1000);
    }

    return NULL;
}

void test_stress()
{
    printf("Starting stress test (timeout: %d seconds)...\n", TEST_TIMEOUT);

    // Set up timeout handler
    signal(SIGALRM, handle_timeout);
    alarm(TEST_TIMEOUT);

    srand(time(NULL));

    // Create and start server
    sockrpc_server *server = sockrpc_server_create("/tmp/stress.sock");
    if (!server)
    {
        printf("Failed to create server\n");
        return;
    }

    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_register(server, "process", string_process_handler);
    sockrpc_server_register(server, "multiply", matrix_multiply_handler);

    sockrpc_server_start(server);
    usleep(100000); // Give server time to start

    // Create clients and their threads
    client_context contexts[NUM_CLIENTS];
    pthread_t threads[NUM_CLIENTS];
    int active_threads = 0;

    for (int i = 0; i < NUM_CLIENTS; i++)
    {
        contexts[i].client = sockrpc_client_create("/tmp/stress.sock");
        if (!contexts[i].client)
        {
            printf("Failed to create client %d\n", i);
            continue;
        }

        contexts[i].client_id = i;
        contexts[i].success_count = 0;
        contexts[i].error_count = 0;
        contexts[i].pending_async = 0;
        pthread_mutex_init(&contexts[i].mutex, NULL);

        pthread_mutex_lock(&g_contexts_mutex);
        g_contexts[i] = &contexts[i];
        pthread_mutex_unlock(&g_contexts_mutex);

        if (pthread_create(&threads[i], NULL, client_thread, &contexts[i]) == 0)
        {
            active_threads++;
        }
        else
        {
            printf("Failed to create thread for client %d\n", i);
            sockrpc_client_destroy(contexts[i].client);
            pthread_mutex_destroy(&contexts[i].mutex);
        }
    }

    if (active_threads == 0)
    {
        printf("No active clients, aborting test\n");
        sockrpc_server_destroy(server);
        return;
    }

    // Wait for all threads to complete
    for (int i = 0; i < NUM_CLIENTS; i++)
    {
        if (g_contexts[i])
        {
            pthread_join(threads[i], NULL);

            pthread_mutex_lock(&g_contexts_mutex);
            g_contexts[i] = NULL;
            pthread_mutex_unlock(&g_contexts_mutex);

            pthread_mutex_destroy(&contexts[i].mutex);
            sockrpc_client_destroy(contexts[i].client);
        }
    }

    // Cancel the alarm
    alarm(0);

    // Print statistics
    int total_success = 0, total_error = 0;
    int expected_ops = running ? OPERATIONS_PER_CLIENT : 0;

    for (int i = 0; i < active_threads; i++)
    {
        printf("Client %d: %d successful, %d failed operations (out of %d max)\n",
               i, contexts[i].success_count, contexts[i].error_count, expected_ops);
        total_success += contexts[i].success_count;
        total_error += contexts[i].error_count;
    }

    printf("\nTotal statistics:\n");
    printf("Successful operations: %d\n", total_success);
    printf("Failed operations: %d\n", total_error);
    printf("Success rate: %.2f%%\n",
           (float)total_success / (total_success + total_error) * 100);

    if (!running)
    {
        printf("Test stopped early due to timeout\n");
    }

    sockrpc_server_destroy(server);
    printf("Stress test completed\n");
}

/* ============================================================
 * Additional Stress Test Scenarios
 * ============================================================ */

/* --- Scenario 2: Rapid connect/disconnect storm --- */
#define RAPID_CYCLES 200

static void test_rapid_connect_disconnect(void)
{
    printf("\n=== Rapid Connect/Disconnect Storm ===\n");
    printf("Running %d rapid connect/disconnect cycles...\n", RAPID_CYCLES);

    unlink("/tmp/stress_rapid.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_rapid.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(100000);

    int success = 0;
    int fail = 0;

    for (int i = 0; i < RAPID_CYCLES; i++) {
        sockrpc_client *client = sockrpc_client_create("/tmp/stress_rapid.sock");
        if (!client) {
            fail++;
            continue;
        }

        /* Make one quick call */
        cJSON *params = cJSON_CreateArray();
        for (int j = 0; j < 5; j++) {
            cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 100));
        }
        cJSON *result = sockrpc_client_call_sync(client, "sort", params);
        if (result) {
            success++;
            cJSON_Delete(result);
        } else {
            fail++;
        }
        sockrpc_client_destroy(client);
    }

    printf("Rapid connect/disconnect: %d successful, %d failed\n", success, fail);
    sockrpc_server_destroy(server);
}

/* --- Scenario 3: Thread explosion (many async calls) --- */
#define ASYNC_FLOOD_COUNT 100

static volatile int async_flood_done = 0;

static void async_flood_callback(cJSON *result)
{
    if (result) cJSON_Delete(result);
    __sync_fetch_and_add(&async_flood_done, 1);
}

static void test_async_flood(void)
{
    printf("\n=== Async Call Flood (%d calls) ===\n", ASYNC_FLOOD_COUNT);

    unlink("/tmp/stress_flood.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_flood.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(100000);

    sockrpc_client *client = sockrpc_client_create("/tmp/stress_flood.sock");
    if (!client) {
        printf("Failed to create client\n");
        sockrpc_server_destroy(server);
        return;
    }

    async_flood_done = 0;

    /* Fire all async calls as fast as possible */
    for (int i = 0; i < ASYNC_FLOOD_COUNT; i++) {
        cJSON *params = cJSON_CreateArray();
        for (int j = 0; j < 10; j++) {
            cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 1000));
        }
        sockrpc_client_call_async(client, "sort", params, async_flood_callback);
    }

    /* Wait for all callbacks to complete with timeout */
    int waited = 0;
    while (async_flood_done < ASYNC_FLOOD_COUNT && waited < 15000) {
        usleep(10000);
        waited += 10;
    }

    printf("Async flood: %d/%d callbacks completed\n", async_flood_done, ASYNC_FLOOD_COUNT);

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
}

/* --- Scenario 4: Server destroy mid-call --- */
static void test_server_destroy_mid_call(void)
{
    printf("\n=== Server Destroy During Active Calls ===\n");

    unlink("/tmp/stress_midcall.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_midcall.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_register(server, "process", string_process_handler);
    sockrpc_server_start(server);
    usleep(100000);

    /* Create several clients making calls */
    sockrpc_client *clients[10];
    int num_clients = 0;
    for (int i = 0; i < 10; i++) {
        clients[i] = sockrpc_client_create("/tmp/stress_midcall.sock");
        if (clients[i]) num_clients++;
    }

    /* Start some async calls */
    for (int i = 0; i < num_clients; i++) {
        cJSON *params = cJSON_CreateArray();
        for (int j = 0; j < 10; j++) {
            cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 100));
        }
        sockrpc_client_call_async(clients[i], "sort", params, async_callback);
    }

    /* Destroy server immediately while calls are in flight */
    printf("Destroying server with %d active clients and pending async calls...\n", num_clients);
    sockrpc_server_destroy(server);

    /* Clean up clients - should not crash */
    for (int i = 0; i < num_clients; i++) {
        sockrpc_client_destroy(clients[i]);
    }

    printf("Server destroy mid-call completed without crash\n");
}

/* --- Scenario 5: Many concurrent clients --- */
#define MANY_CLIENTS 8
#define MANY_OPS 10

static volatile int many_success = 0;
static volatile int many_errors = 0;
static sig_atomic_t many_running = 1;

typedef struct {
    int id;
    int ops;
} many_client_arg;

static void *many_client_thread(void *arg)
{
    many_client_arg *a = (many_client_arg *)arg;

    for (int i = 0; i < a->ops && many_running; i++) {
        sockrpc_client *client = sockrpc_client_create("/tmp/stress_many.sock");
        if (!client) {
            __sync_fetch_and_add(&many_errors, 1);
            continue;
        }

        cJSON *params = cJSON_CreateArray();
        for (int j = 0; j < 10; j++) {
            cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 100));
        }
        cJSON *result = sockrpc_client_call_sync(client, "sort", params);
        if (result) {
            __sync_fetch_and_add(&many_success, 1);
            cJSON_Delete(result);
        } else {
            __sync_fetch_and_add(&many_errors, 1);
        }
        sockrpc_client_destroy(client);
        usleep(1000 + (rand() % 5000));
    }
    return NULL;
}

static void test_many_concurrent_clients(void)
{
    printf("\n=== Many Concurrent Clients (%d threads, %d ops each) ===\n",
           MANY_CLIENTS, MANY_OPS);

    unlink("/tmp/stress_many.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_many.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(100000);

    many_success = 0;
    many_errors = 0;
    many_running = 1;

    pthread_t threads[MANY_CLIENTS];
    many_client_arg args[MANY_CLIENTS];

    for (int i = 0; i < MANY_CLIENTS; i++) {
        args[i].id = i;
        args[i].ops = MANY_OPS;
        pthread_create(&threads[i], NULL, many_client_thread, &args[i]);
    }

    /* Let them run for a bit, then stop */
    sleep(5);
    many_running = 0;

    for (int i = 0; i < MANY_CLIENTS; i++) {
        pthread_join(threads[i], NULL);
    }

    printf("Many concurrent clients: %d successful, %d errors\n", many_success, many_errors);

    sockrpc_server_destroy(server);
}

/* --- Scenario 6: Rapid method re-registration under load --- */
#define REREG_ITERATIONS 50

typedef struct {
    sockrpc_server *server;
    int thread_id;
} rereg_arg;

static cJSON *rereg_handler_a(cJSON *params)
{
    (void)params;
    return cJSON_CreateString("handler_a");
}

static cJSON *rereg_handler_b(cJSON *params)
{
    (void)params;
    return cJSON_CreateString("handler_b");
}

static void *rereg_thread_fn(void *arg)
{
    rereg_arg *a = (rereg_arg *)arg;
    for (int i = 0; i < REREG_ITERATIONS; i++) {
        if (i % 2 == 0) {
            sockrpc_server_register(a->server, "flip", rereg_handler_a);
        } else {
            sockrpc_server_register(a->server, "flip", rereg_handler_b);
        }
        usleep(1000);
    }
    return NULL;
}

static void test_rapid_reregistration(void)
{
    printf("\n=== Rapid Method Re-Registration Under Load ===\n");

    unlink("/tmp/stress_rereg.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_rereg.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "flip", rereg_handler_a);
    sockrpc_server_start(server);
    usleep(100000);

    /* Start re-registration threads */
    pthread_t rthreads[4];
    rereg_arg rargs[4];
    for (int i = 0; i < 4; i++) {
        rargs[i].server = server;
        rargs[i].thread_id = i;
        pthread_create(&rthreads[i], NULL, rereg_thread_fn, &rargs[i]);
    }

    /* Meanwhile, make calls to the flipping method */
    sockrpc_client *client = sockrpc_client_create("/tmp/stress_rereg.sock");
    int calls_made = 0;
    int calls_ok = 0;
    for (int i = 0; i < 200; i++) {
        cJSON *params = cJSON_CreateObject();
        cJSON_AddNumberToObject(params, "i", i);
        cJSON *result = sockrpc_client_call_sync(client, "flip", params);
        calls_made++;
        if (result) {
            calls_ok++;
            cJSON_Delete(result);
        }
        usleep(500);
    }

    for (int i = 0; i < 4; i++) {
        pthread_join(rthreads[i], NULL);
    }

    printf("Rapid re-registration: %d/%d calls succeeded during %d re-registrations per thread\n",
           calls_ok, calls_made, REREG_ITERATIONS);

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
}

/* --- Scenario 7: Large payload stress --- */
#define LARGE_ITERATIONS 10
#define LARGE_PAYLOAD_KB 3

static void test_large_payload_stress(void)
{
    printf("\n=== Large Payload Stress (%d iterations, %d KB each) ===\n",
           LARGE_ITERATIONS, LARGE_PAYLOAD_KB);

    unlink("/tmp/stress_large.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_large.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "process", string_process_handler);
    sockrpc_server_start(server);
    usleep(100000);

    sockrpc_client *client = sockrpc_client_create("/tmp/stress_large.sock");
    if (!client) {
        printf("Failed to create client\n");
        sockrpc_server_destroy(server);
        return;
    }

    /* Build a large string payload */
    int str_len = LARGE_PAYLOAD_KB * 1024;
    char *big_str = malloc(str_len + 1);
    for (int i = 0; i < str_len; i++) {
        big_str[i] = 'a' + (i % 26);
    }
    big_str[str_len] = '\0';

    int success = 0;
    int fail = 0;
    for (int i = 0; i < LARGE_ITERATIONS; i++) {
        cJSON *params = cJSON_CreateObject();
        cJSON_AddStringToObject(params, "text", big_str);
        cJSON *result = sockrpc_client_call_sync(client, "process", params);
        if (result) {
            success++;
            cJSON_Delete(result);
        } else {
            fail++;
        }
    }

    free(big_str);
    printf("Large payload stress: %d successful, %d failed\n", success, fail);

    sockrpc_client_destroy(client);
    sockrpc_server_destroy(server);
}

/* --- Scenario 8: Matrix multiplication concurrent stress --- */
#define MATRIX_CLIENTS 4
#define MATRIX_OPS 5

static volatile int matrix_success = 0;
static volatile int matrix_errors = 0;
static sig_atomic_t matrix_running = 1;

typedef struct {
    int id;
} matrix_client_arg;

static void *matrix_client_thread(void *arg)
{
    matrix_client_arg *a = (matrix_client_arg *)arg;
    (void)a;

    for (int i = 0; i < MATRIX_OPS && matrix_running; i++) {
        sockrpc_client *client = sockrpc_client_create("/tmp/stress_matrix.sock");
        if (!client) {
            __sync_fetch_and_add(&matrix_errors, 1);
            continue;
        }

        cJSON *params = cJSON_CreateObject();
        cJSON *m1 = cJSON_CreateArray();
        cJSON *m2 = cJSON_CreateArray();
        for (int r = 0; r < MATRIX_SIZE; r++) {
            cJSON *row1 = cJSON_CreateArray();
            cJSON *row2 = cJSON_CreateArray();
            for (int c = 0; c < MATRIX_SIZE; c++) {
                cJSON_AddItemToArray(row1, cJSON_CreateNumber(rand() % 10));
                cJSON_AddItemToArray(row2, cJSON_CreateNumber(rand() % 10));
            }
            cJSON_AddItemToArray(m1, row1);
            cJSON_AddItemToArray(m2, row2);
        }
        cJSON_AddItemToObject(params, "matrix1", m1);
        cJSON_AddItemToObject(params, "matrix2", m2);

        cJSON *result = sockrpc_client_call_sync(client, "multiply", params);
        if (result) {
            __sync_fetch_and_add(&matrix_success, 1);
            cJSON_Delete(result);
        } else {
            __sync_fetch_and_add(&matrix_errors, 1);
        }
        sockrpc_client_destroy(client);
        usleep(2000 + (rand() % 8000));
    }
    return NULL;
}

static void test_matrix_concurrent_stress(void)
{
    printf("\n=== Matrix Multiplication Concurrent Stress (%d clients, %d ops) ===\n",
           MATRIX_CLIENTS, MATRIX_OPS);

    unlink("/tmp/stress_matrix.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_matrix.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "multiply", matrix_multiply_handler);
    sockrpc_server_start(server);
    usleep(100000);

    matrix_success = 0;
    matrix_errors = 0;
    matrix_running = 1;

    pthread_t threads[MATRIX_CLIENTS];
    matrix_client_arg args[MATRIX_CLIENTS];

    for (int i = 0; i < MATRIX_CLIENTS; i++) {
        args[i].id = i;
        pthread_create(&threads[i], NULL, matrix_client_thread, &args[i]);
    }

    sleep(8);
    matrix_running = 0;

    for (int i = 0; i < MATRIX_CLIENTS; i++) {
        pthread_join(threads[i], NULL);
    }

    printf("Matrix concurrent stress: %d successful, %d errors\n", matrix_success, matrix_errors);

    sockrpc_server_destroy(server);
}

/* ============================================================
 * Scenario 9: TCP packet segmentation and reassembly (分包粘包)
 *
 * The server uses length-prefixed framing:
 *   [4-byte big-endian length][payload bytes]
 *
 * Unix domain sockets are byte-stream (like TCP) — no message boundaries.
 * These tests deliberately fragment and coalesce messages at the write()
 * level to exercise the recv_buffered partial-read logic in server.c.
 * ============================================================ */

/* Build the wire-format bytes for a JSON-RPC request.
 * Returns a malloc'd buffer; caller frees. Sets *out_len. */
static char *build_wire_message(const char *method, cJSON *params, size_t *out_len)
{
    cJSON *request = cJSON_CreateObject();
    if (!request)
        return NULL;
    cJSON_AddStringToObject(request, "method", method);
    cJSON_AddItemToObject(request, "params", params); /* params ownership transferred */

    char *json = cJSON_Print(request);
    cJSON_Delete(request);
    if (!json)
        return NULL;

    size_t json_len = strlen(json);
    uint32_t net_len = htonl((uint32_t)json_len);

    size_t total = 4 + json_len;
    char *wire = malloc(total);
    if (!wire) {
        free(json);
        return NULL;
    }
    memcpy(wire, &net_len, 4);
    memcpy(wire + 4, json, json_len);
    free(json);

    *out_len = total;
    return wire;
}

/* Helper: connect to a Unix domain socket path, return fd or -1. */
static int connect_to(const char *path)
{
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, path, sizeof(addr.sun_path) - 1);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* Helper: read exactly n bytes from fd (blocking). */
static int read_exact(int fd, char *buf, size_t n)
{
    size_t got = 0;
    while (got < n) {
        ssize_t r = read(fd, buf + got, n - got);
        if (r <= 0)
            return -1; /* EOF or error */
        got += r;
    }
    return 0;
}

/* Helper: write exactly n bytes to fd (blocking). */
static void write_all_local(int fd, const char *buf, size_t n)
{
    size_t sent = 0;
    while (sent < n) {
        ssize_t w = write(fd, buf + sent, n - sent);
        if (w <= 0)
            return; /* error or EOF */
        sent += w;
    }
}

/* Helper: read one framed response from fd, return parsed cJSON or NULL. */
static cJSON *read_one_response(int fd)
{
    unsigned char header[4];
    if (read_exact(fd, (char *)header, 4) != 0)
        return NULL;
    uint32_t msg_len = ntohl(*(uint32_t *)header);
    if (msg_len == 0 || msg_len > MAX_PAYLOAD_SIZE)
        return NULL;
    char *buf = malloc(msg_len + 1);
    if (!buf)
        return NULL;
    if (read_exact(fd, buf, msg_len) != 0) {
        free(buf);
        return NULL;
    }
    buf[msg_len] = '\0';
    cJSON *result = cJSON_Parse(buf);
    free(buf);
    return result;
}

/* --- 9a: 粘包 — multiple complete messages coalesced in a single write() --- */
static void test_coalesced_messages(void)
{
    printf("\n=== Coalesced Messages (粘包: 5 messages in one write) ===\n");

    unlink("/tmp/stress_coalesce.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_coalesce.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(200000);

    int fd = connect_to("/tmp/stress_coalesce.sock");
    if (fd < 0) {
        printf("Failed to connect\n");
        sockrpc_server_destroy(server);
        return;
    }

    /* Build 5 separate messages */
    const int N = 5;
    char *wires[N];
    size_t wire_lens[N];
    size_t total_len = 0;

    for (int i = 0; i < N; i++) {
        cJSON *params = cJSON_CreateArray();
        cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 1000));
        cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 1000));
        wires[i] = build_wire_message("sort", params, &wire_lens[i]);
        if (!wires[i]) {
            printf("Failed to build message %d\n", i);
            break;
        }
        total_len += wire_lens[i];
    }

    /* Coalesce all into ONE write() */
    char *combined = malloc(total_len);
    size_t offset = 0;
    for (int i = 0; i < N; i++) {
        memcpy(combined + offset, wires[i], wire_lens[i]);
        offset += wire_lens[i];
    }
    write_all_local(fd, combined, total_len);
    free(combined);

    /* Read all N responses */
    int success = 0;
    for (int i = 0; i < N; i++) {
        cJSON *resp = read_one_response(fd);
        if (resp) {
            success++;
            cJSON_Delete(resp);
        }
    }
    printf("Coalesced: %d/%d responses received\n", success, N);

    for (int i = 0; i < N; i++)
        free(wires[i]);
    close(fd);
    sockrpc_server_destroy(server);
}

/* --- 9b: 分包 — single message split across many small write() calls --- */
static void test_fragmented_message(void)
{
    printf("\n=== Fragmented Message (分包: 1 message split into tiny writes) ===\n");

    unlink("/tmp/stress_fragment.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_fragment.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(200000);

    int fd = connect_to("/tmp/stress_fragment.sock");
    if (fd < 0) {
        printf("Failed to connect\n");
        sockrpc_server_destroy(server);
        return;
    }

    /* Build one message */
    cJSON *params = cJSON_CreateArray();
    for (int i = 0; i < 10; i++)
        cJSON_AddItemToArray(params, cJSON_CreateNumber(rand() % 1000));
    size_t wire_len = 0;
    char *wire = build_wire_message("sort", params, &wire_len);
    if (!wire) {
        printf("Failed to build message\n");
        sockrpc_server_destroy(server);
        close(fd);
        return;
    }

    /* Send in 1-byte chunks to force maximum fragmentation */
    const int CHUNK = 1; /* extreme: 1 byte per write */
    size_t sent = 0;
    while (sent < wire_len) {
        ssize_t n = write(fd, wire + sent, CHUNK);
        if (n > 0)
            sent += n;
        else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
            continue;
        else
            break;
    }
    free(wire);

    /* Read the single response */
    cJSON *resp = read_one_response(fd);
    printf("Fragmented: response %s\n", resp ? "OK" : "FAILED");
    if (resp)
        cJSON_Delete(resp);

    close(fd);
    sockrpc_server_destroy(server);
}

/* --- 9c: Mixed — coalesced + fragmented in sequence --- */
static void test_mixed_fragment_coalesce(void)
{
    printf("\n=== Mixed Fragment/Coalesce (3 requests, varied fragmentation) ===\n");

    unlink("/tmp/stress_mixed.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_mixed.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(200000);

    int fd = connect_to("/tmp/stress_mixed.sock");
    if (fd < 0) {
        printf("Failed to connect\n");
        sockrpc_server_destroy(server);
        return;
    }

    int total_ok = 0;
    int total_sent = 0;

    /* Request 1: fully fragmented (1 byte at a time) */
    {
        cJSON *p = cJSON_CreateArray();
        cJSON_AddItemToArray(p, cJSON_CreateNumber(42));
        size_t wl = 0;
        char *w = build_wire_message("sort", p, &wl);
        if (w) {
            for (size_t i = 0; i < wl; i++)
                write(fd, w + i, 1);
            free(w);
            total_sent++;
        }
    }

    /* Request 2: header intact, payload fragmented (2 bytes each) */
    {
        cJSON *p = cJSON_CreateArray();
        cJSON_AddItemToArray(p, cJSON_CreateNumber(7));
        cJSON_AddItemToArray(p, cJSON_CreateNumber(13));
        size_t wl = 0;
        char *w = build_wire_message("sort", p, &wl);
        if (w) {
            /* Write 4-byte header whole */
            write(fd, w, 4);
            /* Fragment payload byte-by-byte */
            for (size_t i = 4; i < wl; i++)
                write(fd, w + i, 1);
            free(w);
            total_sent++;
        }
    }

    /* Request 3: coalesced — two messages in one write */
    {
        cJSON *p1 = cJSON_CreateArray();
        cJSON_AddItemToArray(p1, cJSON_CreateNumber(100));
        size_t w1l = 0;
        char *w1 = build_wire_message("sort", p1, &w1l);

        cJSON *p2 = cJSON_CreateArray();
        cJSON_AddItemToArray(p2, cJSON_CreateNumber(200));
        cJSON_AddItemToArray(p2, cJSON_CreateNumber(300));
        size_t w2l = 0;
        char *w2 = build_wire_message("sort", p2, &w2l);

        if (w1 && w2) {
            char *combined = malloc(w1l + w2l);
            memcpy(combined, w1, w1l);
            memcpy(combined + w1l, w2, w2l);
            write(fd, combined, w1l + w2l);
            free(combined);
            free(w1);
            free(w2);
            total_sent += 2;
        }
    }

    usleep(200000); /* give server time to process */

    /* Expect total_sent responses */
    for (int i = 0; i < total_sent; i++) {
        cJSON *resp = read_one_response(fd);
        if (resp) {
            total_ok++;
            cJSON_Delete(resp);
        }
    }
    printf("Mixed fragment/coalesce: %d/%d responses received\n", total_ok, total_sent);

    close(fd);
    sockrpc_server_destroy(server);
}

/* --- 9d: Rapid burst of tiny coalesced messages (stress the buffer accumulation) --- */
#define BURST_ROUNDS 20
#define BURST_PER_ROUND 4

static void test_burst_coalesced(void)
{
    printf("\n=== Burst Coalesced Stress (%d rounds × %d msgs/round) ===\n",
           BURST_ROUNDS, BURST_PER_ROUND);

    unlink("/tmp/stress_burst.sock");
    sockrpc_server *server = sockrpc_server_create("/tmp/stress_burst.sock");
    if (!server) {
        printf("Failed to create server\n");
        return;
    }
    sockrpc_server_register(server, "sort", array_sort_handler);
    sockrpc_server_start(server);
    usleep(200000);

    int fd = connect_to("/tmp/stress_burst.sock");
    if (fd < 0) {
        printf("Failed to connect\n");
        sockrpc_server_destroy(server);
        return;
    }

    int total_expected = BURST_ROUNDS * BURST_PER_ROUND;
    int total_ok = 0;

    for (int round = 0; round < BURST_ROUNDS; round++) {
        /* Build BURST_PER_ROUND messages and coalesce them */
        size_t total_len = 0;
        char *msgs[BURST_PER_ROUND];
        size_t lens[BURST_PER_ROUND];

        for (int j = 0; j < BURST_PER_ROUND; j++) {
            cJSON *p = cJSON_CreateArray();
            cJSON_AddItemToArray(p, cJSON_CreateNumber(rand() % 100));
            msgs[j] = build_wire_message("sort", p, &lens[j]);
            if (msgs[j])
                total_len += lens[j];
        }

        /* Coalesce write */
        char *combined = malloc(total_len);
        size_t off = 0;
        for (int j = 0; j < BURST_PER_ROUND; j++) {
            if (msgs[j]) {
                memcpy(combined + off, msgs[j], lens[j]);
                off += lens[j];
            }
        }
        write_all_local(fd, combined, total_len);
        free(combined);

        for (int j = 0; j < BURST_PER_ROUND; j++)
            free(msgs[j]);

        usleep(1000); /* tiny gap between rounds */
    }

    /* Read all responses */
    for (int i = 0; i < total_expected; i++) {
        cJSON *resp = read_one_response(fd);
        if (resp) {
            total_ok++;
            cJSON_Delete(resp);
        }
    }
    printf("Burst coalesced: %d/%d responses received\n", total_ok, total_expected);

    close(fd);
    sockrpc_server_destroy(server);
}

/* ============================================================
 * Main: run all stress scenarios
 * ============================================================ */
int main()
{
    signal(SIGPIPE, SIG_IGN);

    /* Original stress test */
    test_stress();

    /* Additional stress scenarios */
    test_rapid_connect_disconnect();
    test_async_flood();
    test_server_destroy_mid_call();
    test_many_concurrent_clients();
    test_rapid_reregistration();
    test_large_payload_stress();
    test_matrix_concurrent_stress();

    /* Packet segmentation and reassembly tests */
    test_coalesced_messages();
    test_fragmented_message();
    test_mixed_fragment_coalesce();
    test_burst_coalesced();

    printf("\n=== All stress test scenarios completed ===\n");
    return 0;
}