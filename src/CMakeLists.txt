# OBJECT目标只编译本模块。最终由顶层静态库统一收集，避免每个程序重复编译。
function(fluxgate_add_module target)
    add_library(${target} OBJECT ${ARGN})
    target_link_libraries(${target} PRIVATE fluxgate_options)
    fluxgate_set_warnings(${target})
    target_link_libraries(fluxgate_core PRIVATE ${target})
endfunction()

add_subdirectory(base)
add_subdirectory(config)
add_subdirectory(net)
add_subdirectory(metrics)
add_subdirectory(backend)
add_subdirectory(admission)
