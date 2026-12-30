# Storage I/O backends.
#
# The local (io_uring) backend is always built. Cloud object store backends are
# opt-in so that their SDKs are only needed when you want them:
#
#   cmake .. -DWITH_S3=ON     # Amazon S3 (needs AWS SDK)
#   cmake .. -DWITH_BTRLOG=ON # BtrLog, write-only (needs a Rust nightly
#                             # toolchain; sources in io/btrlog/ffi and
#                             # third-party/btrlog)
#
# To add another store (e.g., GCS): implement io::ObjectStore in io/<store>/,
# add a WITH_<STORE> option below, and a case in io.cc.

option(WITH_S3 "Build the Amazon S3 storage backend" OFF)
option(WITH_BTRLOG "Build the BtrLog (write-only) log backend" OFF)

add_library(milliscale_io STATIC
  ${CMAKE_CURRENT_SOURCE_DIR}/io.cc
  ${CMAKE_CURRENT_SOURCE_DIR}/composite.cc
  ${CMAKE_CURRENT_SOURCE_DIR}/local/local-backend.cc
)
set_target_properties(milliscale_io PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_link_libraries(milliscale_io PUBLIC uring glog)

# Shared by all object store backends: sync requests on helper threads,
# emulating async I/O.
if(WITH_S3)
  target_sources(milliscale_io PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/remote/remote-backend.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/remote/task.cpp
  )
endif()

if(WITH_S3)
  find_package(AWSSDK REQUIRED CONFIG COMPONENTS s3)
  target_sources(milliscale_io PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/s3/s3-store.cc
  )
  target_compile_definitions(milliscale_io PRIVATE MILLISCALE_WITH_S3)
  target_link_libraries(milliscale_io PUBLIC ${AWSSDK_LINK_LIBRARIES})
endif()

# BtrLog through btrlog-ffi (io/btrlog/ffi, a Rust static library over the
# vendored third-party/btrlog), built here with cargo
if(WITH_BTRLOG)
  set(BTRLOG_FFI_DIR "${CMAKE_CURRENT_SOURCE_DIR}/btrlog/ffi")
  find_program(CARGO cargo HINTS "$ENV{HOME}/.cargo/bin")
  if(NOT CARGO)
    message(FATAL_ERROR "cargo not found; WITH_BTRLOG needs a Rust toolchain")
  endif()

  # Keep cargo's output in the build tree, not next to the sources
  set(BTRLOG_CARGO_DIR "${CMAKE_BINARY_DIR}/cargo")
  set(BTRLOG_FFI_LIB "${BTRLOG_CARGO_DIR}/release/libbtrlog_ffi.a")
  # Always run cargo; it is a quick no-op when nothing changed
  add_custom_target(btrlog_ffi_build
    COMMAND ${CARGO} build --release --target-dir "${BTRLOG_CARGO_DIR}"
    WORKING_DIRECTORY "${BTRLOG_FFI_DIR}"
    BYPRODUCTS "${BTRLOG_FFI_LIB}"
    COMMENT "Building btrlog-ffi with cargo"
    USES_TERMINAL
  )
  add_library(btrlog_ffi STATIC IMPORTED)
  set_target_properties(btrlog_ffi PROPERTIES
    IMPORTED_LOCATION "${BTRLOG_FFI_LIB}"
    INTERFACE_INCLUDE_DIRECTORIES "${BTRLOG_FFI_DIR}/include"
  )
  add_dependencies(milliscale_io btrlog_ffi_build)

  target_sources(milliscale_io PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/btrlog/btrlog-backend.cc
  )
  target_compile_definitions(milliscale_io PRIVATE MILLISCALE_WITH_BTRLOG)
  # A Rust staticlib needs these system libraries
  target_link_libraries(milliscale_io PUBLIC btrlog_ffi pthread dl m)
endif()

set(IO_BACKENDS local)
if(WITH_S3)
  list(APPEND IO_BACKENDS s3)
endif()
if(WITH_BTRLOG)
  list(APPEND IO_BACKENDS btrlog)
endif()
message(STATUS "Storage backends: ${IO_BACKENDS}")
