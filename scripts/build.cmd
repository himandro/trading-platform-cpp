@echo off
rem Builds and tests on Windows with the Visual Studio C++ toolchain (MSVC + the CMake/Ninja that ship with it).
rem Usage: scripts\build.cmd [release|debug]
setlocal
set PRESET=%1
if "%PRESET%"=="" set PRESET=release
for /f "usebackq tokens=*" %%i in (`"%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" -latest -property installationPath`) do set VS=%%i
call "%VS%\VC\Auxiliary\Build\vcvars64.bat" >nul || exit /b 1
set PATH=%VS%\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin;%VS%\Common7\IDE\CommonExtensions\Microsoft\CMake\Ninja;%PATH%
cmake --preset %PRESET% || exit /b 1
cmake --build --preset %PRESET% || exit /b 1
ctest --test-dir build\%PRESET% --output-on-failure || exit /b 1
