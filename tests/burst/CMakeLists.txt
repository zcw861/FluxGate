# 回环突发实验只复用头文件中的描述符所有权封装，不链接网关的转发代码。
foreach(peer IN ITEMS fluxgate_burst_peer fluxgate_burst_peer_trace)
    add_executable(${peer} BurstPeer.cpp)
    set_target_properties(${peer} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
    target_link_libraries(${peer} PRIVATE fluxgate_options)
    fluxgate_set_warnings(${peer})
endforeach()
# 单独编译诊断端，常规对照使用原来的recv和六列输出。
target_compile_definitions(fluxgate_burst_peer_trace PRIVATE FLUXGATE_TRACE_PEER=1)

if(Python3_Interpreter_FOUND)
    add_test(NAME fluxgate_isolated_burst_report
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_isolated_report.py")
    add_test(NAME fluxgate_burst_peer_io
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_peer.py"
                     "$<TARGET_FILE:fluxgate_burst_peer>")
    set_tests_properties(fluxgate_burst_peer_io PROPERTIES TIMEOUT 20)
    add_test(NAME fluxgate_burst_measurement
             COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/check_driver.py"
                     "$<TARGET_FILE:fluxgate>" "$<TARGET_FILE:fluxgate_burst_peer>"
                     "$<TARGET_FILE:fluxgate_burst_peer_trace>")
    set_tests_properties(fluxgate_burst_measurement PROPERTIES TIMEOUT 60)
endif()
