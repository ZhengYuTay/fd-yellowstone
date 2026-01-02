#include "local-pragmas.h"

#include "geys_methods.hxx"
#include "../../util/shmem/fd_shmem_private.h"

#include <iostream>
#include <memory>
#include <string>
#include <cstring>
#include <stdio.h>
#include <thread>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"
#include "absl/strings/str_format.h"

#include <grpc/impl/channel_arg_names.h>

extern "C" {
#include "../../util/fd_util.h"
#include "../../util/log/fd_log.h"
#include "geys_fd_loop.h"
}

ABSL_FLAG(std::string, mount_path, "/mnt/.fd", "Mount path for shared memory workspaces");
ABSL_FLAG(uint16_t, port, 8754, "Server port for the service");
ABSL_FLAG(std::string, funk_wksp, "fd1_funk.wksp", "Funk workspace");
ABSL_FLAG(std::string, store_wksp, "fd1_store.wksp", "Store workspace");
ABSL_FLAG(std::string, notify_wksp, "fd1_replay_out.wksp", "Source of replay notifications");
ABSL_FLAG(std::string, replay_exec_wksp, "fd1_replay_exec.wksp", "Source of replay->exec transaction messages");
ABSL_FLAG(std::string, exec_replay_wksp, "fd1_exec_replay.wksp", "Source of exec->replay completion messages");
ABSL_FLAG(int, grpc_max_ping_strikes, 0, "Max ping strikes before GOAWAY (0 = unlimited).");
ABSL_FLAG(int, grpc_min_recv_ping_interval_ms, 0, "Min ms between client pings when streams are active.");
ABSL_FLAG(bool, grpc_permit_keepalive_without_calls, true, "Permit keepalive pings without active RPCs.");

void
RunServer(uint16_t port, geys_fd_ctx_t * loop_ctx) {
  std::string server_address = absl::StrFormat("0.0.0.0:%d", port);
  GeyserServiceImpl service( loop_ctx );

  grpc::EnableDefaultHealthCheckService(true);
  grpc::reflection::InitProtoReflectionServerBuilderPlugin();
  grpc::ServerBuilder builder;
  builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PING_STRIKES,
                             absl::GetFlag(FLAGS_grpc_max_ping_strikes));
  builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS,
                             absl::GetFlag(FLAGS_grpc_min_recv_ping_interval_ms));
  builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS,
                             absl::GetFlag(FLAGS_grpc_permit_keepalive_without_calls) ? 1 : 0);
  // Listen on the given address without any authentication mechanism.
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  // One thread for development
  grpc::ResourceQuota quota;
  quota.SetMaxThreads(1);
  builder.SetResourceQuota(quota);
  // Register "service" as the instance through which we'll communicate with
  // clients. In this case it corresponds to an *synchronous* service.
  builder.RegisterService(&service);
  // Finally assemble the server.
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  std::cout << "Server listening on " << server_address << std::endl;

  // Wait for the server to shutdown. Note that some other thread must be
  // responsible for shutting down the server for this call to ever return.
  server->Wait();
}

int main(int argc, char** argv) {
  fd_boot( &argc, &argv );

  absl::ParseCommandLine(argc, argv);
  absl::InitializeLog();

  auto mount_path = absl::GetFlag(FLAGS_mount_path);
  snprintf( fd_shmem_private_base, sizeof(fd_shmem_private_base), "%s", mount_path.c_str() );
  fd_shmem_private_base_len = (ulong)strlen( fd_shmem_private_base );

  geys_fd_loop_args_t loop_args;
  snprintf( loop_args.funk_wksp,   sizeof(loop_args.funk_wksp),   "%s", absl::GetFlag(FLAGS_funk_wksp).c_str()   );
  snprintf( loop_args.store_wksp,  sizeof(loop_args.store_wksp),  "%s", absl::GetFlag(FLAGS_store_wksp).c_str()  );
  snprintf( loop_args.notify_wksp, sizeof(loop_args.notify_wksp), "%s", absl::GetFlag(FLAGS_notify_wksp).c_str() );
  snprintf( loop_args.replay_exec_wksp, sizeof(loop_args.replay_exec_wksp), "%s", absl::GetFlag(FLAGS_replay_exec_wksp).c_str() );
  snprintf( loop_args.exec_replay_wksp, sizeof(loop_args.exec_replay_wksp), "%s", absl::GetFlag(FLAGS_exec_replay_wksp).c_str() );
  geys_fd_ctx_t * loop_ctx = geys_fd_init( &loop_args );

  std::thread tid([loop_ctx](){ geys_fd_loop(loop_ctx); });

  RunServer(absl::GetFlag(FLAGS_port), loop_ctx);

  tid.join();

  fd_halt();
  return 0;
}
