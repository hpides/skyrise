set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 26)

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
    add_compile_definitions(
        SKYRISE_DEBUG=1

        BOOST_STACKTRACE_LINK
        BOOST_STACKTRACE_USE_BACKTRACE
        BOOST_STACKTRACE_BACKTRACE_FORCE_STATIC)
else()
    add_compile_definitions(
        SKYRISE_DEBUG=0

        BOOST_STACKTRACE_USE_NOOP)
endif()

if(NOT SKYRISE_ENABLE_SIGNAL_HANDLER_TESTS)
    add_compile_definitions(
        SKYRISE_SIGNAL_HANDLER_EXIT=1
    )
else()
    add_compile_definitions(
        SKYRISE_SIGNAL_HANDLER_EXIT=0
    )
endif()

# Base warnings
list(APPEND compile_options -pthread -Wall -Wextra -Wpedantic -Werror)
# Suppressed warnings
list(APPEND compile_options -Wno-deprecated-declarations -Wno-unknown-pragmas)
# Additional warnings
list(APPEND compile_options -Wshadow -Wnull-dereference -Wdouble-promotion -Wformat=2)

# Specific flags to exploit Graviton2 processor features (c.f. https://github.com/aws/aws-graviton-getting-started)
if (CMAKE_HOST_SYSTEM_PROCESSOR STREQUAL "aarch64" AND SKYRISE_BUILD_GRAVITON2)
    message(STATUS "Graviton2 optimizations enabled")
    list(APPEND compile_options -mcpu=neoverse-n1)
endif()

# Release-specific optimizations: hide symbols for better devirtualization/inlining and enable dead code elimination.
if(NOT CMAKE_BUILD_TYPE STREQUAL "Debug")
    list(APPEND compile_options -fvisibility=hidden -fvisibility-inlines-hidden -ffunction-sections -fdata-sections)
    add_link_options(-Wl,--gc-sections)
endif()

add_compile_options(${compile_options})

include_directories(
    ${PROJECT_SOURCE_DIR}/src/lib
    ${PROJECT_SOURCE_DIR}/third_party/cxxopts/include
    ${PROJECT_SOURCE_DIR}/third_party/magic_enum/include
)

add_subdirectory(benchmark)
add_subdirectory(bin)
add_subdirectory(lib)
add_subdirectory(test)
