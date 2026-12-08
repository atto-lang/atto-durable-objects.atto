cmake_minimum_required(VERSION 3.20)
project(ores_durable_objects VERSION 0.1.0 LANGUAGES CXX)
include(CTest)
find_package(Threads REQUIRED)
find_package(SQLite3 3.35 REQUIRED)

# Standalone SQLite storage reference retained from main.
add_executable(sqlite_durable_storage_test tests/SqliteDurableStoreTest.cpp)
target_include_directories(sqlite_durable_storage_test PRIVATE src/native)
target_compile_features(sqlite_durable_storage_test PRIVATE cxx_std_17)
target_compile_options(sqlite_durable_storage_test PRIVATE
  $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall -Wextra -Wpedantic -Werror -UNDEBUG>)
target_link_libraries(sqlite_durable_storage_test PRIVATE SQLite::SQLite3 Threads::Threads)

# Tenant-scoped persisted keyed FIFO runtime introduced by PR #2.
add_library(ores_durable_objects STATIC native/tenant_runtime.cpp)
target_include_directories(ores_durable_objects PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
target_compile_features(ores_durable_objects PUBLIC cxx_std_17)
target_link_libraries(ores_durable_objects PUBLIC SQLite::SQLite3 Threads::Threads)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
  target_compile_options(ores_durable_objects PRIVATE -Wall -Wextra -Wpedantic -Werror)
endif()

# Host-only workflow effect-command replay oracle; no AttoLang guest proof.
add_executable(durable_workflow_replay_oracle_test tests/WorkflowReplayOracleTest.cpp)
target_include_directories(durable_workflow_replay_oracle_test PRIVATE src/native)
target_compile_features(durable_workflow_replay_oracle_test PRIVATE cxx_std_17)
target_compile_options(durable_workflow_replay_oracle_test PRIVATE
  $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall -Wextra -Wpedantic -Werror -UNDEBUG>)

if(BUILD_TESTING)
  add_test(NAME durable_workflow_replay_oracle COMMAND durable_workflow_replay_oracle_test)
  add_test(NAME sqlite_durable_storage_test COMMAND sqlite_durable_storage_test)
  add_executable(durable_isolate_queues_test native/tests/durable_isolate_queues_test.cpp)
  target_link_libraries(durable_isolate_queues_test PRIVATE ores_durable_objects)
  target_compile_options(durable_isolate_queues_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  add_executable(durable_persisted_fence_guard_test native/tests/durable_persisted_fence_guard_test.cpp)
  target_link_libraries(durable_persisted_fence_guard_test PRIVATE ores_durable_objects)
  target_compile_options(durable_persisted_fence_guard_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  add_test(NAME durable_persisted_fence_guard COMMAND durable_persisted_fence_guard_test)
  add_test(NAME durable_isolate_queues COMMAND durable_isolate_queues_test)
  set_tests_properties(durable_isolate_queues PROPERTIES TIMEOUT 30)
  add_executable(primary_backup_store_v1_test native/tests/primary_backup_store_v1_test.cpp)
  target_include_directories(primary_backup_store_v1_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(primary_backup_store_v1_test PRIVATE cxx_std_17)
  target_compile_options(primary_backup_store_v1_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(primary_backup_store_v1_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME primary_backup_process_pair COMMAND primary_backup_store_v1_test)
  set_tests_properties(primary_backup_process_pair PROPERTIES TIMEOUT 30)
  add_executable(actor_sync_test native/tests/actor_sync_test.cpp)
  target_include_directories(actor_sync_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(actor_sync_test PRIVATE cxx_std_17)
  target_compile_options(actor_sync_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(actor_sync_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME actor_sync_two_process_reference COMMAND actor_sync_test)
  set_tests_properties(actor_sync_two_process_reference PROPERTIES TIMEOUT 30)
  add_executable(actor_sync_hardening_test native/tests/actor_sync_hardening_test.cpp)
  target_include_directories(actor_sync_hardening_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(actor_sync_hardening_test PRIVATE cxx_std_17)
  target_compile_options(actor_sync_hardening_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(actor_sync_hardening_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME actor_sync_hardening_reference COMMAND actor_sync_hardening_test)
  set_tests_properties(actor_sync_hardening_reference PROPERTIES TIMEOUT 30)
  add_executable(actor_sync_crash_recovery_test native/tests/actor_sync_crash_recovery_test.cpp)
  target_include_directories(actor_sync_crash_recovery_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(actor_sync_crash_recovery_test PRIVATE cxx_std_17)
  target_compile_options(actor_sync_crash_recovery_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(actor_sync_crash_recovery_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME actor_sync_crash_recovery_reference COMMAND actor_sync_crash_recovery_test)
  set_tests_properties(actor_sync_crash_recovery_reference PROPERTIES TIMEOUT 30)
  add_executable(actor_sync_cart_e2e_test native/tests/actor_sync_cart_e2e_test.cpp)
  target_include_directories(actor_sync_cart_e2e_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(actor_sync_cart_e2e_test PRIVATE cxx_std_17)
  target_compile_options(actor_sync_cart_e2e_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(actor_sync_cart_e2e_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME actor_sync_cart_host_reference COMMAND actor_sync_cart_e2e_test)
  set_tests_properties(actor_sync_cart_host_reference PROPERTIES TIMEOUT 30)
  add_executable(actor_sync_projection_migration_test native/tests/actor_sync_projection_migration_test.cpp)
  target_include_directories(actor_sync_projection_migration_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(actor_sync_projection_migration_test PRIVATE cxx_std_17)
  target_compile_options(actor_sync_projection_migration_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(actor_sync_projection_migration_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME actor_sync_projection_migration_reference COMMAND actor_sync_projection_migration_test)
  set_tests_properties(actor_sync_projection_migration_reference PROPERTIES TIMEOUT 30)
  add_executable(snapshot_admission_v1_test native/tests/snapshot_admission_v1_test.cpp)
  target_include_directories(snapshot_admission_v1_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/native/include")
  target_compile_features(snapshot_admission_v1_test PRIVATE cxx_std_17)
  target_compile_options(snapshot_admission_v1_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  target_link_libraries(snapshot_admission_v1_test PRIVATE SQLite::SQLite3 Threads::Threads)
  add_test(NAME snapshot_admission_v1 COMMAND snapshot_admission_v1_test)
  set_tests_properties(snapshot_admission_v1 PROPERTIES TIMEOUT 30)
endif()

# Optional, authorized LLVM IsolateVM integration check. The separate LLVM
# repository is NOT fetched or mirrored here. Provide its include root from a
# locally available, separately authorized exact checkout.
option(ORES_DURABLE_TEST_LLVM_ADAPTER "Build LLVM OresVM adapter lifecycle test" OFF)
set(ORESVM_INCLUDE_DIR "" CACHE PATH "Authorized oreslang-source.llvm/src/main/cpp include root")
if(BUILD_TESTING AND ORES_DURABLE_TEST_LLVM_ADAPTER)
  if(NOT EXISTS "${ORESVM_INCLUDE_DIR}/oreslang/runtime/OresVM.hpp")
    message(FATAL_ERROR "ORESVM_INCLUDE_DIR must point to an authorized OresVM header checkout")
  endif()
  add_executable(durable_llvm_adapter_lifecycle_test
    native/tests/durable_llvm_adapter_lifecycle_test.cpp)
  target_compile_features(durable_llvm_adapter_lifecycle_test PRIVATE cxx_std_17)
  target_compile_definitions(durable_llvm_adapter_lifecycle_test PRIVATE ORES_DURABLE_TESTING=1)
  target_include_directories(durable_llvm_adapter_lifecycle_test PRIVATE "${ORESVM_INCLUDE_DIR}")
  target_link_libraries(durable_llvm_adapter_lifecycle_test PRIVATE ores_durable_objects)
  target_compile_options(durable_llvm_adapter_lifecycle_test PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror;-UNDEBUG>)
  add_test(NAME durable_llvm_adapter_lifecycle COMMAND durable_llvm_adapter_lifecycle_test)
  set_tests_properties(durable_llvm_adapter_lifecycle PROPERTIES TIMEOUT 30)
endif()
