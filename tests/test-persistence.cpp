/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <margo.h>
#include <yokan/server.h>
#include <yokan/client.h>
#include <yokan/database.h>
#include <yokan/collection.h>
#include <cstring>
#include <string>
#include "available-backends.h"
#include "munit/munit.h"

/*
 * Stopping a provider must close its database, not erase it: a provider
 * later started with the same configuration has to find the data again.
 */

static const uint16_t provider_id = 42;

struct test_context {
    margo_instance_id mid;
    hg_addr_t         addr;
    yk_client_t       client;
    yk_provider_t     provider;
    yk_database_handle_t dbh;
    const char*       backend;
};

static bool is_persistent(const char* backend)
{
    static const char* in_memory[] = {
        "array", "map", "unordered_map", "set", "unordered_set", NULL
    };
    for(unsigned i = 0; in_memory[i]; i++)
        if(strcmp(backend, in_memory[i]) == 0) return false;
    return true;
}

static void start_service(struct test_context* context)
{
    context->mid = margo_init("na+sm", MARGO_SERVER_MODE, 0, 0);
    munit_assert_not_null(context->mid);
    munit_assert_int(margo_addr_self(context->mid, &context->addr), ==, HG_SUCCESS);
    auto config = make_provider_config(context->backend);
    struct yk_provider_args args = YOKAN_PROVIDER_ARGS_INIT;
    yk_return_t ret = yk_provider_register(
            context->mid, provider_id, config.c_str(), &args, &context->provider);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    ret = yk_client_init(context->mid, &context->client);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    ret = yk_database_handle_create(context->client,
            context->addr, provider_id, true, &context->dbh);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
}

/* If destroy_provider is false, margo_finalize is left to stop the provider */
static void stop_service(struct test_context* context, bool destroy_provider)
{
    yk_return_t ret = yk_database_handle_release(context->dbh);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    ret = yk_client_finalize(context->client);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    margo_addr_free(context->mid, context->addr);
    if(destroy_provider) {
        ret = yk_provider_destroy(context->provider);
        munit_assert_int(ret, ==, YOKAN_SUCCESS);
    }
    margo_finalize(context->mid);
}

static void* test_context_setup(const MunitParameter params[], void* user_data)
{
    (void)user_data;
    auto context = new test_context{};
    context->backend = munit_parameters_get(params, "backend");
    remove_backend_files(context->backend);
    return context;
}

static void test_context_tear_down(void* fixture)
{
    auto context = static_cast<test_context*>(fixture);
    remove_backend_files(context->backend);
    delete context;
}

static MunitResult test_restart(const MunitParameter params[], void* data)
{
    auto context = static_cast<test_context*>(data);
    if(!is_persistent(context->backend)) return MUNIT_SKIP;
    const bool destroy_provider =
        strcmp(munit_parameters_get(params, "stop"), "destroy") == 0;

    start_service(context);

    // some backends only support key/value pairs, others only collections
    yk_return_t ret = yk_put(context->dbh, 0, "key", 3, "value", 5);
    const bool has_kv = ret != YOKAN_ERR_OP_UNSUPPORTED;
    if(has_kv) munit_assert_int(ret, ==, YOKAN_SUCCESS);

    yk_id_t id = 0;
    ret = yk_collection_create(context->dbh, "coll", 0);
    const bool has_docs = ret != YOKAN_ERR_OP_UNSUPPORTED;
    if(has_docs) {
        munit_assert_int(ret, ==, YOKAN_SUCCESS);
        ret = yk_doc_store(context->dbh, "coll", 0, "document", 8, &id);
        munit_assert_int(ret, ==, YOKAN_SUCCESS);
    }
    munit_assert_true(has_kv || has_docs);

    // restart twice to check that reopening does not damage anything either
    for(int i = 0; i < 2; i++) {
        stop_service(context, destroy_provider);
        start_service(context);

        char buffer[16];
        if(has_kv) {
            size_t vsize = sizeof(buffer);
            ret = yk_get(context->dbh, 0, "key", 3, buffer, &vsize);
            munit_assert_int(ret, ==, YOKAN_SUCCESS);
            munit_assert_size(vsize, ==, 5);
            munit_assert_memory_equal(5, buffer, "value");
        }
        if(has_docs) {
            size_t dsize = sizeof(buffer);
            ret = yk_doc_load(context->dbh, "coll", 0, id, buffer, &dsize);
            munit_assert_int(ret, ==, YOKAN_SUCCESS);
            munit_assert_size(dsize, ==, 8);
            munit_assert_memory_equal(8, buffer, "document");
        }
    }

    stop_service(context, destroy_provider);
    return MUNIT_OK;
}

static MunitResult test_dropped_collection(const MunitParameter params[], void* data)
{
    (void)params;
    auto context = static_cast<test_context*>(data);
    if(!is_persistent(context->backend)) return MUNIT_SKIP;

    start_service(context);

    yk_return_t ret = yk_collection_create(context->dbh, "coll", 0);
    if(ret == YOKAN_ERR_OP_UNSUPPORTED) {
        stop_service(context, true);
        return MUNIT_SKIP;
    }
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    yk_id_t id = 0;
    ret = yk_doc_store(context->dbh, "coll", 0, "document", 8, &id);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    ret = yk_collection_drop(context->dbh, "coll", 0);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);

    stop_service(context, true);
    start_service(context);

    uint8_t exists = 1;
    ret = yk_collection_exists(context->dbh, "coll", 0, &exists);
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    munit_assert_int(exists, ==, 0);

    stop_service(context, true);
    return MUNIT_OK;
}

static char* stop_params[] = {
    (char*)"destroy", (char*)"finalize", NULL
};

static MunitParameterEnum restart_params[] = {
  { (char*)"backend", (char**)available_backends },
  { (char*)"stop", stop_params },
  { NULL, NULL }
};

static MunitParameterEnum drop_params[] = {
  { (char*)"backend", (char**)available_backends },
  { NULL, NULL }
};

static MunitTest test_suite_tests[] = {
    { (char*) "/persistence/restart", test_restart,
        test_context_setup, test_context_tear_down, MUNIT_TEST_OPTION_NONE, restart_params },
    { (char*) "/persistence/dropped_collection", test_dropped_collection,
        test_context_setup, test_context_tear_down, MUNIT_TEST_OPTION_NONE, drop_params },
    { NULL, NULL, NULL, NULL, MUNIT_TEST_OPTION_NONE, NULL }
};

static const MunitSuite test_suite = {
    (char*) "/yk/provider", test_suite_tests, NULL, 1, MUNIT_SUITE_OPTION_NONE
};

int main(int argc, char* argv[MUNIT_ARRAY_PARAM(argc + 1)])
{
    return munit_suite_main(&test_suite, (void*) "yk", argc, argv);
}
