cmake_minimum_required(VERSION 3.22...4.3)

project(skyrise
    VERSION 2.0.0
    LANGUAGES C CXX)

option(SKYRISE_BUILD_GRAVITON2 "Enable Graviton2 specific processor features" ON)
option(SKYRISE_ENABLE_CCACHE "Enable build caching with Ccache" ON)
option(SKYRISE_ENABLE_THINLTO_CACHE "Cache optimized ThinLTO objects when using Clang and ELF LLD" ON)
option(SKYRISE_ENABLE_CLANG_FORMAT "Provide explicit Clang-Format targets" ON)
option(SKYRISE_ENABLE_CLANG_TIDY "Enable static analysis with Clang-Tidy" OFF)
option(SKYRISE_ENABLE_CPPCHECK "Enable static analysis with Cppcheck" OFF)
option(SKYRISE_ENABLE_CPPLINT "Enable static analysis with Cpplint" OFF)
option(SKYRISE_ENABLE_GOOGLE_ADDRESS_SANITIZER "Enable memory corruption detection with ASan" OFF)
option(SKYRISE_ENABLE_GOOGLE_LEAK_SANITIZER "Enable memory leak detection with LSan" OFF)
option(SKYRISE_ENABLE_GOOGLE_THREAD_SANITIZER "Enable data race detection with TSan" OFF)
option(SKYRISE_ENABLE_GOOGLE_UNDEFINED_BEHAVIOR_SANITIZER "Enable undefined behavior detection with UBSan" OFF)
option(SKYRISE_ENABLE_LLVM_COV "Enable code coverage with llvm-cov" OFF)
option(SKYRISE_ENABLE_SIGNAL_HANDLER_TESTS "Enable execution of signal handler tests" OFF)

set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_PACKAGE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/pkg)
file(MAKE_DIRECTORY ${CMAKE_PACKAGE_OUTPUT_DIRECTORY})

# Limit concurrent links independently of compilation. LTO links can otherwise exhaust memory.
set(SKYRISE_LINK_JOBS 2 CACHE STRING "Maximum concurrent linker jobs with Ninja")
if(NOT SKYRISE_LINK_JOBS MATCHES "^[1-9][0-9]*$")
    message(FATAL_ERROR "SKYRISE_LINK_JOBS must be a positive integer")
endif()
set_property(GLOBAL PROPERTY JOB_POOLS link_jobs=${SKYRISE_LINK_JOBS})
set(CMAKE_JOB_POOL_LINK link_jobs)

enable_testing()

# Set compiler settings for third-party and Skyrise sources
include(cmake/CompilerSettings.cmake)

# Locate third-party packages
set(aws-lambda-runtime_DIR cmake)
set(OPENSSL_USE_STATIC_LIBS ON)
find_package(OpenSSL REQUIRED)
# Set crypto_LIBRARY for s2n's Findcrypto.cmake (transitive AWS SDK dependency)
set(crypto_LIBRARY ${OPENSSL_CRYPTO_LIBRARY} CACHE FILEPATH "Path to libcrypto" FORCE)
set(crypto_INCLUDE_DIR ${OPENSSL_INCLUDE_DIR} CACHE PATH "Path to OpenSSL headers" FORCE)
find_package(aws-lambda-runtime CONFIG REQUIRED)
find_package(CURL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(AWSSDK REQUIRED COMPONENTS dynamodb ec2 elasticfilesystem events glue iam lambda logs monitoring pricing s3 sqs
    ssm xray)
find_package(Boost REQUIRED)
# Arrow libraries are tightly coupled: Dataset depends on Acero, Acero depends on Compute, Parquet depends on Arrow
find_package(Arrow REQUIRED)
get_filename_component(ARROW_DIR ${Arrow_CONFIG} DIRECTORY)
find_package(Parquet REQUIRED HINTS ${ARROW_DIR})
find_package(ArrowCompute REQUIRED HINTS ${ARROW_DIR})
find_package(ArrowAcero REQUIRED HINTS ${ARROW_DIR})
find_package(ArrowDataset REQUIRED HINTS ${ARROW_DIR})

# Add third-party sources
add_subdirectory(third_party EXCLUDE_FROM_ALL)

# Set formatter as well as static and dynamic analyzers just for Skyrise sources
include(cmake/Formatter.cmake)
include(cmake/StaticAnalyzers.cmake)
include(cmake/DynamicAnalyzers.cmake)

# Sources
add_subdirectory(src)
