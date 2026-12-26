/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <array>
#include <string>
#include <cstring>
#include <unistd.h>
#include "test-common-setup.hpp"

struct waiter_args {
    yk_database_handle_t dbh;
    int32_t              mode;
    const char*          key;
    size_t               ksize;
    uint8_t              flag;
    yk_return_t          ret;
};

static void waiter_ult(void* x)
{
    auto args = static_cast<waiter_args*>(x);
    args->ret = yk_exists(args->dbh, args->mode, args->key, args->ksize, &args->flag);
}

/**
 * @brief Check that several clients can wait on the same key at the
 * same time, and that all of them wake up when the key is put.
 */
static MunitResult test_multiple_waiters(const MunitParameter params[], void* data)
{
    (void)params;
    struct kv_test_context* context = (struct kv_test_context*)data;
    yk_database_handle_t dbh = context->dbh;
    yk_return_t ret;

    const char* key = "some_key";
    const size_t ksize = strlen(key);

    /* a deadlocked provider blocks the whole process, including any timer
     * of the runtime, so only a signal can make this test fail */
    alarm(30);

    ABT_pool pool = ABT_POOL_NULL;
    margo_get_handler_pool(context->mid, &pool);

    std::array<waiter_args, 3> args;
    std::array<ABT_thread, 3> ults;
    for(size_t i = 0; i < args.size(); i++) {
        args[i] = waiter_args{dbh, context->mode|YOKAN_MODE_WAIT,
                              key, ksize, 0, YOKAN_SUCCESS};
        int err = ABT_thread_create(pool, waiter_ult, &args[i],
                                    ABT_THREAD_ATTR_NULL, &ults[i]);
        munit_assert_int(err, ==, ABT_SUCCESS);
    }

    /* let all the waiters reach the provider before the key exists */
    margo_thread_sleep(context->mid, 500);

    ret = yk_put(dbh, context->mode|YOKAN_MODE_NOTIFY, key, ksize, NULL, 0);

    /* if the backend doesn't support waiting, the waiters have already returned */
    for(auto& ult : ults) {
        ABT_thread_join(ult);
        ABT_thread_free(&ult);
    }
    alarm(0);

    for(auto& a : args) {
        SKIP_IF_NOT_IMPLEMENTED(a.ret);
    }
    munit_assert_int(ret, ==, YOKAN_SUCCESS);
    for(auto& a : args) {
        munit_assert_int(a.ret, ==, YOKAN_SUCCESS);
        munit_assert_int(a.flag, ==, 1);
    }

    return MUNIT_OK;
}

static char* no_rdma_params[] = {
    (char*)"true", (char*)"false", (char*)NULL };

static MunitParameterEnum test_params[] = {
    { (char*)"backend", (char**)available_backends },
    { (char*)"no-rdma", (char**)no_rdma_params },
    { NULL, NULL }
};

static MunitTest test_suite_tests[] = {
    { (char*) "/multiple_waiters", test_multiple_waiters,
        kv_test_common_context_setup, kv_test_common_context_tear_down,
        MUNIT_TEST_OPTION_NONE, test_params },
    { NULL, NULL, NULL, NULL, MUNIT_TEST_OPTION_NONE, NULL }
};

static const MunitSuite test_suite = {
    (char*) "/yk/wait", test_suite_tests, NULL, 1, MUNIT_SUITE_OPTION_NONE
};

int main(int argc, char* argv[MUNIT_ARRAY_PARAM(argc + 1)]) {
    return munit_suite_main(&test_suite, (void*) "yk", argc, argv);
}
