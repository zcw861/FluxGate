# FluxGate 顶层构建脚本：定义版本、C++ 标准、核心库、主程序、测试和安装规则。
cmake_minimum_required(VERSION 4.4)
project(FluxGate VERSION 1.2.0 LANGUAGES CXX)

# 是否构建 CTest 单元测试。发布环境只需要二进制时可设置为 OFF。
option(FLUXGATE_BUILD_TESTS "Build FluxGate unit tests" ON)

# Debug 排错开关：同时启用 AddressSanitizer 与 UndefinedBehaviorSanitizer。
option(FLUXGATE_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

# 网关和测试共用标准C++11，不启用GNU扩展。
set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 导出 compile_commands.json，便于 clangd、静态分析和 IDE 获取真实编译参数。
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# 加载项目自定义 CMake 模块，其中统一维护 GCC/Clang/MSVC 告警选项。
list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(CompilerWarnings)

# std::thread 在 Linux 上需要 pthread；使用导入目标保证编译和链接参数正确。
find_package(Threads REQUIRED)

# 每个模块编译一次，统一归档到fluxgate_core，主程序与测试共用实现。
add_library(fluxgate_options INTERFACE)
target_include_directories(fluxgate_options INTERFACE
    "${PROJECT_SOURCE_DIR}/src"
    "${PROJECT_SOURCE_DIR}/include"
)
target_link_libraries(fluxgate_options INTERFACE Threads::Threads)

# 检测选项必须同时应用到模块源文件和最终链接步骤。
if(FLUXGATE_ENABLE_SANITIZERS AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(fluxgate_options INTERFACE -fsanitize=address,undefined -fno-omit-frame-pointer)
    target_link_options(fluxgate_options INTERFACE -fsanitize=address,undefined)
endif()

add_library(fluxgate_core
    src/Backend.cpp
    src/BackendPool.cpp
    src/ClientAcceptor.cpp
    src/HealthChecker.cpp
    src/ManagementServer.cpp
    src/ProxySession.cpp
    src/Worker.cpp
)

target_link_libraries(fluxgate_core PUBLIC fluxgate_options)
fluxgate_set_warnings(fluxgate_core)
add_subdirectory(src)

# 主程序只保留进程生命周期和 Acceptor，网络核心来自 fluxgate_core。
add_executable(fluxgate src/main.cpp)
target_link_libraries(fluxgate PRIVATE fluxgate_core)
fluxgate_set_warnings(fluxgate)

# cmake --install 可安装可执行文件与默认配置。
install(TARGETS fluxgate RUNTIME DESTINATION bin)
install(FILES config/fluxgate.conf DESTINATION etc/fluxgate)

# 顶层启用CTest，保证在构建根目录可以发现所有子目录的测试。
if(FLUXGATE_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
