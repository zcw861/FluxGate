# 回环突发实验只复用头文件中的描述符所有权封装，不链接网关的转发代码。
add_executable(fluxgate_burst_peer BurstPeer.cpp)
set_target_properties(fluxgate_burst_peer PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
target_link_libraries(fluxgate_burst_peer PRIVATE fluxgate_options)
fluxgate_set_warnings(fluxgate_burst_peer)

if(Python3_Interpreter_FOUND)
    add_test(NAME fluxgate_isolated_burst_report
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_isolated_report.py")
    add_test(NAME fluxgate_burst_peer_io
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_peer.py"
                     "$<TARGET_FILE:fluxgate_burst_peer>")
    set_tests_properties(fluxgate_burst_peer_io PROPERTIES TIMEOUT 20)
    add_test(NAME fluxgate_burst_measurement
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_driver.py"
                     "$<TARGET_FILE:fluxgate>" "$<TARGET_FILE:fluxgate_burst_peer>")
    set_tests_properties(fluxgate_burst_measurement PROPERTIES TIMEOUT 60)
endif()
