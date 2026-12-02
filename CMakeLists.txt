cmake_minimum_required(VERSION 3.24)
project(caramel_horizon VERSION 0.1.0 LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Caramel CONFIG REQUIRED)

# Header-only library
add_library(caramel_horizon INTERFACE)
target_include_directories(caramel_horizon INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:include>
)
target_link_libraries(caramel_horizon INTERFACE Caramel::caramel)
add_library(Caramel::horizon ALIAS caramel_horizon)

# Tests
include(CTest)
if(BUILD_TESTING)
  add_executable(horizon_unit tests/horizon.cpp)
  target_link_libraries(horizon_unit PRIVATE caramel_horizon)
  target_compile_options(horizon_unit PRIVATE -Wall -Wextra -Wno-unused-parameter)
  add_test(NAME horizon_unit COMMAND horizon_unit)
endif()

# Install
install(TARGETS caramel_horizon EXPORT CaramelHorizonTargets)
install(DIRECTORY include/ DESTINATION include)
install(EXPORT CaramelHorizonTargets
  NAMESPACE Caramel::
  DESTINATION lib/cmake/CaramelHorizon
)
