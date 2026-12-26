# 仅在测试构建中创建独立后端，不加入网关安装清单。
add_executable(fluxgate_test_upstream TestUpstream.cpp)
set_target_properties(fluxgate_test_upstream PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
target_link_libraries(fluxgate_test_upstream PRIVATE fluxgate_core)
fluxgate_set_warnings(fluxgate_test_upstream)

if(Python3_Interpreter_FOUND)
    add_test(NAME fluxgate_timeout_load
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_timeout_load.py")
    add_test(NAME fluxgate_test_upstream_io
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_upstream.py"
                     "$<TARGET_FILE:fluxgate_test_upstream>")
    set_tests_properties(fluxgate_test_upstream_io PROPERTIES TIMEOUT 20)
endif()
