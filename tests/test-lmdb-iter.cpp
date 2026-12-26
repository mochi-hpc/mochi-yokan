/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <yokan/backend.hpp>
#include <yokan/filters.hpp>
#include "munit.h"
#include "available-backends.h"

static MunitResult test_failing_callback(const MunitParameter params[], void* data)
{
    (void)params;
    (void)data;
#ifndef YOKAN_HAS_LMDB
    return MUNIT_SKIP;
#else
    yokan::DatabaseInterface* db = nullptr;
    auto status = yokan::DatabaseFactory::makeDatabase("lmdb",
        "{\"path\":\"/tmp/lmdb-test-iter\",\"create_if_missing\":true}", &db);
    munit_assert_int((int)status, ==, (int)yokan::Status::OK);

    char keys[]     = "ab";
    char vals[]     = "cd";
    size_t sizes[]  = {1, 1};
    auto keys_umem  = yokan::UserMem{ keys, 2 };
    auto vals_umem  = yokan::UserMem{ vals, 2 };
    auto sizes_umem = yokan::BasicUserMem<size_t>{ sizes, 2 };
    status = db->put(0, keys_umem, sizes_umem, vals_umem, sizes_umem);
    munit_assert_int((int)status, ==, (int)yokan::Status::OK);

    auto from_key = yokan::UserMem{ nullptr, 0 };
    auto filter   = yokan::FilterFactory::makeKeyValueFilter(
            MARGO_INSTANCE_NULL, 0, from_key);
    munit_assert_not_null(filter.get());

    /* the error returned by the callback is reported by iter */
    status = db->iter(0, 0, from_key, filter, false,
        [](const yokan::UserMem&, const yokan::UserMem&) {
            return yokan::Status::IOError;
        });
    munit_assert_int((int)status, ==, (int)yokan::Status::IOError);

    /* and does not prevent iterating again */
    size_t count = 0;
    status = db->iter(0, 0, from_key, filter, false,
        [&count](const yokan::UserMem&, const yokan::UserMem&) {
            count += 1;
            return yokan::Status::OK;
        });
    munit_assert_int((int)status, ==, (int)yokan::Status::OK);
    munit_assert_size(count, ==, 2);

    db->destroy();
    delete db;
    return MUNIT_OK;
#endif
}

static MunitTest test_suite_tests[] = {
    { (char*) "/failing-callback", test_failing_callback,
        NULL, NULL, MUNIT_TEST_OPTION_NONE, NULL },
    { NULL, NULL, NULL, NULL, MUNIT_TEST_OPTION_NONE, NULL }
};

static const MunitSuite test_suite = {
    (char*) "/yk/lmdb-iter", test_suite_tests, NULL, 1, MUNIT_SUITE_OPTION_NONE
};

int main(int argc, char* argv[MUNIT_ARRAY_PARAM(argc + 1)]) {
    return munit_suite_main(&test_suite, (void*) "yk", argc, argv);
}
