add_library_unity(
  duckdb_accelerator
  OBJECT
  mutation_recorder.cpp
  capture_registry.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_accelerator>
    PARENT_SCOPE)
