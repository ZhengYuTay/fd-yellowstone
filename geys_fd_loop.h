#ifndef HEADER_fd_src_app_geys_fd_loop_h
#define HEADER_fd_src_app_geys_fd_loop_h

#ifdef __cplusplus
extern "C" {
#endif

struct geys_fd_loop_args {
  char funk_wksp[ 32 ];
  char store_wksp[ 32 ];
  char notify_wksp[ 32 ];
  char replay_exec_wksp[ 32 ];
  char exec_replay_wksp[ 32 ];
};

typedef struct geys_fd_loop_args geys_fd_loop_args_t;
typedef struct geys_fd_ctx geys_fd_ctx_t;
typedef struct geys_filter geys_filter_t;

geys_fd_ctx_t * geys_fd_init( geys_fd_loop_args_t * args );

void geys_fd_loop( geys_fd_ctx_t * ctx );

geys_filter_t * geys_get_filter( geys_fd_ctx_t * ctx );

#ifdef __cplusplus
}
#endif

#endif /* HEADER_fd_src_app_geys_fd_loop_h */
