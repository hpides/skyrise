# Check build type
if(CMAKE_CONFIGURATION_TYPES)
    message(FATAL_ERROR "Use a single-configuration generator (Ninja) with separate Debug and Release build directories")
endif()
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()
set(BUILD_TYPES Debug Release RelWithDebInfo MinSizeRel)
set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS ${BUILD_TYPES})
if(NOT CMAKE_BUILD_TYPE IN_LIST BUILD_TYPES)
    message(FATAL_ERROR "Unknown build type: ${CMAKE_BUILD_TYPE}")
endif()

# Check compiler
if(CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 22.1)
        message(FATAL_ERROR "Outdated Clang version: ${CMAKE_CXX_COMPILER_VERSION}")
    endif()
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 11.4)
        message(FATAL_ERROR "Outdated GCC version: ${CMAKE_CXX_COMPILER_VERSION}")
    endif()
else()
    message(FATAL_ERROR "Unsupported compiler: ${CMAKE_CXX_COMPILER_ID}")
endif()

# Check compiler cache
if(SKYRISE_ENABLE_CCACHE)
    find_program(CCACHE ccache)
    if(CCACHE)
        # Use CMake's launcher interface so paths and arguments remain correctly quoted.
        # Honor CCACHE_DIR when supplied by the caller; otherwise share the cache across build types.
        if(DEFINED ENV{CCACHE_DIR})
            set(SKYRISE_CCACHE_DIR "$ENV{CCACHE_DIR}")
        else()
            set(SKYRISE_CCACHE_DIR "${CMAKE_SOURCE_DIR}/ccache")
        endif()
        set(CMAKE_C_COMPILER_LAUNCHER "${CMAKE_COMMAND};-E;env;CCACHE_DIR=${SKYRISE_CCACHE_DIR};${CCACHE}")
        set(CMAKE_CXX_COMPILER_LAUNCHER "${CMAKE_C_COMPILER_LAUNCHER}")
        message(STATUS "Ccache enabled")
    else()
        message(FATAL_ERROR "Ccache requested but executable not found")
    endif()
endif()

# Activate link time optimization for non-debug builds
if(NOT CMAKE_BUILD_TYPE STREQUAL "Debug")
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION TRUE)
    if(SKYRISE_ENABLE_THINLTO_CACHE AND CMAKE_CXX_COMPILER_ID STREQUAL "Clang"
            AND CMAKE_CXX_COMPILER_LINKER_ID STREQUAL "LLD" AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
        # Cache the existing ThinLTO optimization work across links without changing optimization levels.
        # Older CMake versions without linker identification simply leave this optional cache disabled.
        add_link_options("LINKER:--thinlto-cache-dir=${CMAKE_BINARY_DIR}/thinlto-cache"
            "LINKER:--thinlto-cache-policy=cache_size_bytes=2g:cache_size=10%")
        message(STATUS "ThinLTO cache enabled")
    endif()
endif()

# Generate compile_commands.json for Clang-based tools
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
