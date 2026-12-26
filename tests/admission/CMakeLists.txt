# 分配失败与网络故障的链接封装仅用于接入恢复测试。
add_executable(fluxgate_admission_recovery AdmissionRecovery.cpp)
target_link_libraries(fluxgate_admission_recovery PRIVATE fluxgate_core)
fluxgate_set_warnings(fluxgate_admission_recovery)
target_link_options(fluxgate_admission_recovery PRIVATE
    "LINKER:--wrap=epoll_ctl"
    "LINKER:--wrap=connect"
    # Linux的operator new和new[]在64位和32位下分别使用下列符号。
    "LINKER:--wrap=_Znwm" "LINKER:--wrap=_Znwj"
    "LINKER:--wrap=_Znam" "LINKER:--wrap=_Znaj"
)
add_test(NAME fluxgate_admission_recovery COMMAND fluxgate_admission_recovery)
set_tests_properties(fluxgate_admission_recovery PROPERTIES TIMEOUT 30)
