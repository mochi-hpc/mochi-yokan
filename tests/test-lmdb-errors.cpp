/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#include <yokan/backend.hpp>
#include "munit.h"
#include "available-backends.h"
#include <cstring>

/* The client always sends key sizes that match the key buffer, so these
 * errors can only be provoked by calling the backend directly. */
static MunitResult test_invalid_ksizes(const MunitParameter params[], void* data)
{
    (void)params;
    (void)data;
#ifndef YOKAN_HAS_LMDB
    return MUNIT_SKIP;
#else
    yokan::DatabaseInterface* db = nullptr;
    auto status = yokan::DatabaseFactory::makeDatabase("lmdb",
        "{\"path\":\"/tmp/lmdb-test-errors\",\"create_if_missing\":true}", &db);
    munit_assert_int((int)status, ==, (int)yokan::Status::OK);

    char key[]          = "abc";
    size_t valid_size   = 3;
    size_t invalid_size = 4;
    size_t vsize        = 0;
    uint8_t flag        = 0;
    auto keys    = yokan::UserMem{ key, 3 };
    auto valid   = yokan::BasicUserMem<size_t>{ &valid_size, 1 };
    auto invalid = yokan::BasicUserMem<size_t>{ &invalid_size, 1 };
    auto vsizes  = yokan::BasicUserMem<size_t>{ &vsize, 1 };
    auto flags   = yokan::BitField{ &flag, 1 };

    /* a failed call must not prevent the ones that follow */
    status = db->exists(0, keys, invalid, flags);
    munit_assert_int((int)status, ==, (int)yokan::Status::InvalidArg);
    status = db->exists(0, keys, valid, flags);
    munit_assert_int((int)status, ==, (int)yokan::Status::OK);

    status = db->length(0, keys, invalid, vsizes);
    munit_assert_int((int)status, ==, (int)yokan::Status::InvalidArg);
    status = db->length(0, keys, valid, vsizes);
    munit_assert_int((int)status, ==, (int)yokan::Status::OK);

    db->destroy();
    delete db;
    return MUNIT_OK;
#endif
}

static MunitTest test_suite_tests[] = {
    { (char*) "/invalid-ksizes", test_invalid_ksizes,
        NULL, NULL, MUNIT_TEST_OPTION_NONE, NULL },
    { NULL, NULL, NULL, NULL, MUNIT_TEST_OPTION_NONE, NULL }
};

static const MunitSuite test_suite = {
    (char*) "/yk/lmdb-errors", test_suite_tests, NULL, 1, MUNIT_SUITE_OPTION_NONE
};

int main(int argc, char* argv[MUNIT_ARRAY_PARAM(argc + 1)]) {
    return munit_suite_main(&test_suite, (void*) "yk", argc, argv);
}
