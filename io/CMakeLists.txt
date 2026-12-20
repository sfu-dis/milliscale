# Storage I/O backends.
#
# The local (io_uring) backend is always built. Cloud object store backends are
# opt-in so that their SDKs are only needed when you want them:
#
#   cmake .. -DWITH_S3=ON     # Amazon S3 (needs AWS SDK)
#
# To add another store (e.g., GCS): implement io::ObjectStore in io/<store>/,
# add a WITH_<STORE> option below, and a case in io.cc.

option(WITH_S3 "Build the Amazon S3 storage backend" OFF)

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

set(IO_BACKENDS local)
if(WITH_S3)
  list(APPEND IO_BACKENDS s3)
endif()
message(STATUS "Storage backends: ${IO_BACKENDS}")
