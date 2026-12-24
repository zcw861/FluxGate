target_sources(fluxgate PRIVATE main.cpp)
target_link_libraries(fluxgate PRIVATE fluxgate_core)
fluxgate_set_warnings(fluxgate)
