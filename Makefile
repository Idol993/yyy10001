# ============================================================
# 高并发百万级消息内存队列中间件 - 构建脚本
#
# 特性：
#   * 仅依赖C++17标准库，无任何第三方库
#   * 自动识别 x86_64 / aarch64 架构
#   * 支持交叉编译：make CROSS_COMPILE=aarch64-linux-gnu-
#   * 可选内存检测埋点：make MEM_TRACK=1
# ============================================================

# -------- 工具链配置 --------
CXX       ?= $(CROSS_COMPILE)g++
AR        ?= $(CROSS_COMPILE)ar
OBJCOPY   ?= $(CROSS_COMPILE)objcopy

# 自动检测目标架构（若指定了CROSS_COMPILE则通过编译器检测）
ARCH      ?= $(shell $(CXX) -dumpmachine | cut -d- -f1)

# -------- 编译选项 --------
CXXSTD    := -std=c++17
WARN      := -Wall -Wextra -Wpedantic -Wnon-virtual-dtor -Woverloaded-virtual \
             -Wunused -Wconversion -Wsign-conversion -Wnull-dereference

# Release默认，可 make DEBUG=1 切换
ifeq ($(DEBUG),1)
  BUILD   := debug
  OPT     := -O0 -g3 -ggdb -D_GLIBCXX_DEBUG
else
  BUILD   := release
  # 架构相关优化
  ifeq ($(ARCH),x86_64)
    OPT   := -O3 -march=native -mtune=native -g -DNDEBUG
  else ifeq ($(ARCH),aarch64)
    OPT   := -O3 -mcpu=native -g -DNDEBUG
  else
    OPT   := -O3 -g -DNDEBUG
  endif
endif

# 可选内存追踪埋点：make MEM_TRACK=1
ifeq ($(MEM_TRACK),1)
  MEMDEF  := -DMQ_ENABLE_MEMORY_TRACKER
else
  MEMDEF  :=
endif

# 链接线程库（Linux标准）
LDFLAGS   := -pthread
CXXFLAGS  := $(CXXSTD) $(WARN) $(OPT) $(MEMDEF) -Iinclude -fPIC

# -------- 路径 --------
SRC_DIR   := src
INC_DIR   := include/mq
TEST_DIR  := test
BUILD_DIR := build/$(BUILD)
OBJ_DIR   := $(BUILD_DIR)/obj
LIB_DIR   := $(BUILD_DIR)/lib
BIN_DIR   := $(BUILD_DIR)/bin

# -------- 源文件列表 --------
LIB_SRCS  := $(wildcard $(SRC_DIR)/*.cpp)
LIB_OBJS  := $(patsubst $(SRC_DIR)/%.cpp,$(OBJ_DIR)/%.o,$(LIB_SRCS))
LIB_TARGET:= $(LIB_DIR)/libmq.a

TEST_SRC  := $(TEST_DIR)/unit_test.cpp
TEST_BIN  := $(BIN_DIR)/unit_test

BENCH_SRC := $(TEST_DIR)/benchmark.cpp
BENCH_BIN := $(BIN_DIR)/benchmark

DEMO_SRC  := $(TEST_DIR)/demo_mpmc.cpp
DEMO_BIN  := $(BIN_DIR)/demo_mpmc

MODES_SRC := $(TEST_DIR)/demo_modes.cpp
MODES_BIN := $(BIN_DIR)/demo_modes

# -------- 默认目标 --------
.PHONY: all clean test bench demo modes help dirs

all: dirs $(LIB_TARGET) $(TEST_BIN) $(BENCH_BIN) $(DEMO_BIN) $(MODES_BIN)
	@echo ""
	@echo "=== Build complete: $(BUILD) / arch=$(ARCH) ==="
	@echo "  Static lib : $(LIB_TARGET)"
	@echo "  Unit test  : $(TEST_BIN)"
	@echo "  Benchmark  : $(BENCH_BIN)"
	@echo "  MPMC Demo  : $(DEMO_BIN)"
	@echo "  Modes Demo : $(MODES_BIN)"
	@echo ""

# -------- 目录创建 --------
dirs:
	@mkdir -p $(OBJ_DIR) $(LIB_DIR) $(BIN_DIR)

# -------- 静态库 --------
$(LIB_TARGET): $(LIB_OBJS)
	$(AR) rcs $@ $^
	@echo "  AR      $@"

$(OBJ_DIR)/%.o: $(SRC_DIR)/%.cpp
	$(CXX) $(CXXFLAGS) -c $< -o $@
	@echo "  CXX     $<"

# -------- 单元测试 --------
$(TEST_BIN): $(TEST_SRC) $(LIB_TARGET)
	$(CXX) $(CXXFLAGS) $< -o $@ -L$(LIB_DIR) -lmq $(LDFLAGS)
	@echo "  LD      $@"

# -------- 压测工具 --------
$(BENCH_BIN): $(BENCH_SRC) $(LIB_TARGET)
	$(CXX) $(CXXFLAGS) $< -o $@ -L$(LIB_DIR) -lmq $(LDFLAGS)
	@echo "  LD      $@"

# -------- MPMC Demo --------
$(DEMO_BIN): $(DEMO_SRC) $(LIB_TARGET)
	$(CXX) $(CXXFLAGS) $< -o $@ -L$(LIB_DIR) -lmq $(LDFLAGS)
	@echo "  LD      $@"

# -------- Modes Demo --------
$(MODES_BIN): $(MODES_SRC) $(LIB_TARGET)
	$(CXX) $(CXXFLAGS) $< -o $@ -L$(LIB_DIR) -lmq $(LDFLAGS)
	@echo "  LD      $@"

# -------- 运行目标 --------
test: $(TEST_BIN)
	@echo "=== Running Unit Tests ==="
	@$(TEST_BIN)

bench: $(BENCH_BIN)
	@echo "=== Running Benchmark (quick mode, scale=5) ==="
	@$(BENCH_BIN) 5

bench-full: $(BENCH_BIN)
	@echo "=== Running Full Benchmark ==="
	@$(BENCH_BIN) 1

demo: $(DEMO_BIN)
	@echo "=== Running MPMC Demo (4P 4C 100000 msgs 128B) ==="
	@$(DEMO_BIN) 4 4 100000 128

modes: $(MODES_BIN)
	@echo "=== Running Modes Comparison Demo (50000 msgs 128B batch=64) ==="
	@$(MODES_BIN) 50000 128 64

# -------- 清理 --------
clean:
	rm -rf build/

# -------- 依赖生成 --------
-include $(LIB_OBJS:.o=.d)
$(OBJ_DIR)/%.o: $(SRC_DIR)/%.cpp | dirs
	$(CXX) $(CXXFLAGS) -MMD -c $< -o $@

# -------- 帮助 --------
help:
	@echo "MQ Middleware Build System"
	@echo ""
	@echo "Targets:"
	@echo "  all           - Build libmq.a, unit_test, benchmark (default)"
	@echo "  test          - Build and run unit tests"
	@echo "  bench         - Run benchmark (quick, scale=5)"
	@echo "  bench-full    - Run full benchmark (scale=1, may take minutes)"
	@echo "  demo          - Build and run MPMC demo"
	@echo "  modes         - Build and run consumption modes comparison demo"
	@echo "  clean         - Remove all build artifacts"
	@echo "  help          - Show this message"
	@echo ""
	@echo "Variables:"
	@echo "  DEBUG=1       - Debug build (O0, asserts on)"
	@echo "  MEM_TRACK=1   - Enable memory tracker (overrides global new/delete)"
	@echo "  CROSS_COMPILE - Prefix for cross toolchain (e.g. aarch64-linux-gnu-)"
	@echo "  ARCH          - Override arch detection (x86_64 | aarch64)"
	@echo ""
	@echo "Examples:"
	@echo "  make                                    # release, host arch"
	@echo "  make DEBUG=1 MEM_TRACK=1                # debug with memory checks"
	@echo "  make CROSS_COMPILE=aarch64-linux-gnu-   # cross compile for ARM64"
	@echo "  make test                               # run unit tests after build"
