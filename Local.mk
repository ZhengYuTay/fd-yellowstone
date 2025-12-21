# Location of grpc installation prefix (https://github.com/grpc/grpc)
# Override via `make FD_GRPC_PKG=/path/to/prefix ...`
FD_GRPC_PKG ?= /data/ubuntu/pkg

ifdef FD_USING_CLANG
CPPFLAGS += -Wno-gnu-zero-variadic-macro-arguments
else
CPPFLAGS += -Wno-variadic-macros
endif
CPPFLAGS += -isystem src/app/grpc/third_party/protobuf/src
CPPFLAGS += -isystem src/app/grpc/third_party/abseil-cpp
CPPFLAGS += -isystem $(FD_GRPC_PKG)/include

# grpc/absl headers can require C++20 (std::weak_ordering)
$(OBJDIR)/obj/app/fd-yellowstone/%.o: CXXFLAGS += -std=c++20
$(OBJDIR)/obj/app/fd-yellowstone/%.d: CXXFLAGS += -std=c++20

GRPC_LIBS += -Wl,--start-group $(wildcard $(FD_GRPC_PKG)/lib/libgrpc*.a) -Wl,--end-group
GRPC_LIBS += -Wl,--start-group $(wildcard $(FD_GRPC_PKG)/lib/libupb_*.a) -Wl,--end-group
GRPC_LIBS += -Wl,--start-group $(wildcard $(FD_GRPC_PKG)/lib/libprotobuf*.a) $(wildcard $(FD_GRPC_PKG)/lib64/libprotobuf*.a) -Wl,--end-group
GRPC_LIBS += -Wl,--start-group $(wildcard $(FD_GRPC_PKG)/lib/libabsl_*.a) $(wildcard $(FD_GRPC_PKG)/lib64/libabsl_*.a) -Wl,--end-group
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libprotoc.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libgpr.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libaddress_sorting.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libcares.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libre2.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libssl.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libcrypto.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libz.a
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libutf8_range_lib.a

ifneq ($(wildcard $(FD_GRPC_PKG)/lib64/libutf8_validity.a),)
GRPC_LIBS += $(FD_GRPC_PKG)/lib64/libutf8_validity.a
else ifneq ($(wildcard $(FD_GRPC_PKG)/lib/libutf8_validity.a),)
GRPC_LIBS += $(FD_GRPC_PKG)/lib/libutf8_validity.a
endif

GRPC_LIBS += -pthread -ldl

ifneq ($(firstword $(wildcard /usr/lib*/libsystemd.so) $(wildcard /usr/lib*/libsystemd.a)),)
GRPC_LIBS += -lsystemd
endif

$(call make-bin,fd_grpc_geyser,geyser_server geys_methods geys_filter geys_fd_loop geyser.grpc.pb geyser.pb solana-storage.pb,fd_discof fd_disco fd_flamenco fd_reedsol fd_funk fd_tango fd_choreo fd_waltz fd_ballet fd_util,$(SECP256K1_LIBS) $(GRPC_LIBS))

$(call make-unit-test,test_geyser_client,test_geyser_client geyser.grpc.pb geyser.pb solana-storage.pb,fd_discof fd_disco fd_flamenco fd_reedsol fd_funk fd_tango fd_choreo fd_waltz fd_ballet fd_util,$(SECP256K1_LIBS) $(GRPC_LIBS))
