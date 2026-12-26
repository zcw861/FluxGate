# 保留原有build/fluxgate_tests位置，测试配置以仓库根目录为基准。
add_executable(fluxgate_tests fluxgate_tests.cpp)
set_target_properties(fluxgate_tests PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
target_link_libraries(fluxgate_tests PRIVATE fluxgate_core)
target_compile_definitions(fluxgate_tests PRIVATE FLUXGATE_SOURCE_DIR="${PROJECT_SOURCE_DIR}")
fluxgate_set_warnings(fluxgate_tests)

# 故障注入只影响单元测试，生产程序仍直接调用系统接口。
target_link_options(fluxgate_tests PRIVATE
    "LINKER:--wrap=write"
    "LINKER:--wrap=listen"
)
add_test(NAME fluxgate_tests COMMAND fluxgate_tests)

# 只在显式构建测试程序时链接计时封装，正式网关、默认构建和安装均不引入这些符号。
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(fluxgate_trace EXCLUDE_FROM_ALL trace_gateway.cpp "${PROJECT_SOURCE_DIR}/src/app/main.cpp")
    set_target_properties(fluxgate_trace PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
    target_link_libraries(fluxgate_trace PRIVATE fluxgate_core)
    target_link_options(fluxgate_trace PRIVATE
        "LINKER:--wrap=listen" "LINKER:--wrap=epoll_wait"
        "LINKER:--wrap=accept4" "LINKER:--wrap=connect" "LINKER:--wrap=recv" "LINKER:--wrap=send")
    fluxgate_set_warnings(fluxgate_trace)
endif()

find_package(Python3 QUIET COMPONENTS Interpreter)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_subdirectory(worker)
    add_subdirectory(admission)
    add_subdirectory(metrics)
    add_subdirectory(upstream)
    add_subdirectory(burst)
endif()
if(Python3_Interpreter_FOUND)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        add_test(NAME fluxgate_worker_deadlines
            COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/worker/check_deadlines.py"
                    "$<TARGET_FILE:fluxgate>")
        set_tests_properties(fluxgate_worker_deadlines PROPERTIES TIMEOUT 30)
        add_test(NAME fluxgate_worker_stats
            COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_worker_stats.py"
                    "$<TARGET_FILE:fluxgate>")
        set_tests_properties(fluxgate_worker_stats PROPERTIES TIMEOUT 30)
        add_test(NAME fluxgate_worker_scaling
            COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_worker_scaling.py")
    endif()
    add_test(NAME fluxgate_capacity_timing
        COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/capacity_timing.py")
    add_test(NAME fluxgate_soak_resources
        COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_soak_resources.py")
    add_test(NAME fluxgate_merge_soak
        COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_merge_soak.py")
    add_test(NAME fluxgate_benchmark_config
        COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/benchmark_config.py"
                "$<TARGET_FILE:fluxgate>")
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND Python3_VERSION VERSION_GREATER_EQUAL "3.11")
        add_test(NAME fluxgate_capacity_recovery
            COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/capacity_recovery.py"
                    "$<TARGET_FILE:fluxgate>")
        set_tests_properties(fluxgate_capacity_recovery PROPERTIES TIMEOUT 45)
    endif()
    add_test(NAME fluxgate_lifecycle
        COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/connection_lifecycle.py"
                "$<TARGET_FILE:fluxgate>")
    set_tests_properties(fluxgate_lifecycle PROPERTIES TIMEOUT 45)
endif()
