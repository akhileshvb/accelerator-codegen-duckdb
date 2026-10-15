set(TEST_ACCELERATOR_OBJECTS
    test_accelerator_mutation_recorder.cpp test_transaction_precommit_ordering.cpp
    test_database_level_capture.cpp)

add_library(test_accelerator OBJECT ${TEST_ACCELERATOR_OBJECTS})
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:test_accelerator>
    PARENT_SCOPE)
