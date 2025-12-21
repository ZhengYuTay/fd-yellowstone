#define _DEFAULT_SOURCE

#include "geys_fd_loop.h"
#include "geys_filter.h"
#include "../../util/fd_util.h"
#include "../../util/log/fd_log.h"
#include "../../funk/fd_funk.h"
#include "../../discof/replay/fd_replay_tile.h"
#include "../../disco/fd_txn_p.h"
#include "../../discof/replay/fd_exec.h"
#include "../../tango/fd_tango_base.h"
#include "../../util/wksp/fd_wksp_private.h"
#include "../../disco/topo/fd_topo.h"
#include "../../disco/store/fd_store.h"
#include <unistd.h>

#define SHAM_LINK_CONTEXT geys_fd_ctx_t
#define SHAM_LINK_NAME    replay_sham_link
#include "sham_link.h"

#define SHAM_LINK_CONTEXT geys_fd_ctx_t
#define SHAM_LINK_NAME    replay_exec_sham_link
#include "sham_link.h"

#define SHAM_LINK_CONTEXT geys_fd_ctx_t
#define SHAM_LINK_NAME    exec_replay_sham_link
#include "sham_link.h"

#define GEYS_TXN_CACHE_MAX  (1UL<<14)
#define GEYS_TXN_CACHE_MASK (GEYS_TXN_CACHE_MAX-1UL)

struct geys_txn_cache_entry {
  ulong key;
  int   valid;
  fd_txn_p_t txn;
};

struct geys_txn_cache {
  struct geys_txn_cache_entry * entries;
};

typedef struct geys_txn_cache geys_txn_cache_t;

static inline ulong
geys_txn_cache_key( ulong bank_idx, ulong txn_idx ) {
  return (bank_idx<<32) | (txn_idx & 0xffffffffUL);
}

static inline void
geys_txn_cache_init( geys_txn_cache_t * cache ) {
  cache->entries = (struct geys_txn_cache_entry *)aligned_alloc( alignof(struct geys_txn_cache_entry),
                                                                 GEYS_TXN_CACHE_MAX * sizeof(struct geys_txn_cache_entry) );
  if( FD_UNLIKELY( !cache->entries ) ) FD_LOG_ERR(( "failed to allocate txn cache" ));
  memset( cache->entries, 0, GEYS_TXN_CACHE_MAX * sizeof(struct geys_txn_cache_entry) );
}

static inline void
geys_txn_cache_put( geys_txn_cache_t * cache, ulong key, fd_txn_p_t const * txn ) {
  ulong idx = fd_ulong_hash( key ) & GEYS_TXN_CACHE_MASK;
  struct geys_txn_cache_entry * entry = &cache->entries[ idx ];
  entry->key = key;
  entry->valid = 1;
  fd_memcpy( &entry->txn, txn, sizeof(fd_txn_p_t) );
}

static inline fd_txn_p_t *
geys_txn_cache_take( geys_txn_cache_t * cache, ulong key ) {
  ulong idx = fd_ulong_hash( key ) & GEYS_TXN_CACHE_MASK;
  struct geys_txn_cache_entry * entry = &cache->entries[ idx ];
  if( !entry->valid || entry->key!=key ) return NULL;
  entry->valid = 0;
  return &entry->txn;
}

struct geys_fd_ctx {
  fd_spad_t * spad;
  fd_funk_t funk_ljoin[1];
  fd_funk_t * funk;
  fd_store_t * store;
  replay_sham_link_t * replay_notify;
  replay_exec_sham_link_t * replay_exec;
  exec_replay_sham_link_t * exec_replay;
  geys_filter_t * filter;
  fd_replay_slot_completed_t last_slot_completed;
  geys_txn_cache_t txn_cache;
};
typedef struct geys_fd_ctx geys_fd_ctx_t;

geys_fd_ctx_t *
geys_fd_init( geys_fd_loop_args_t * args ) {
  geys_fd_ctx_t * ctx = (geys_fd_ctx_t *)malloc(sizeof(geys_fd_ctx_t));
  memset( ctx, 0, sizeof(geys_fd_ctx_t) );

  fd_wksp_t * funk_wksp = fd_wksp_attach( args->funk_wksp );
  if( FD_UNLIKELY( !funk_wksp ))
    FD_LOG_ERR(( "unable to attach to \"%s\"\n\tprobably does not exist or bad permissions", args->funk_wksp ));
  fd_wksp_tag_query_info_t info;
  ulong tag = 1;
  if( fd_wksp_tag_query( funk_wksp, &tag, 1, &info, 1 ) <= 0 ) {
    FD_LOG_ERR(( "workspace does not contain a funk" ));
  }
  void * funk_shmem = fd_wksp_laddr_fast( funk_wksp, info.gaddr_lo );
  for( int t = 0; t < 10; t++ ) {
    ctx->funk = fd_funk_join( ctx->funk_ljoin, funk_shmem );
    if( ctx->funk ) break;
    FD_LOG_WARNING(( "failed to join funk" ));
    sleep( 1 );
  }
  if( FD_UNLIKELY( !ctx->funk ))
    FD_LOG_ERR(( "failed to join funk" ));

  fd_wksp_t * store_wksp = fd_wksp_attach( args->store_wksp );
  if( FD_UNLIKELY( !store_wksp ))
    FD_LOG_ERR(( "unable to attach to \"%s\"\n\tprobably does not exist or bad permissions", args->store_wksp ));
  if( fd_wksp_tag_query( store_wksp, &tag, 1, &info, 1 ) <= 0 ) {
    FD_LOG_ERR(( "workspace does not contain a store" ));
  }
  void * store_shmem = fd_wksp_laddr_fast( store_wksp, info.gaddr_lo );
  fd_store_t * store = fd_store_join( store_shmem );
  if( FD_UNLIKELY( !store ))
    FD_LOG_ERR(( "failed to join store" ));
  ctx->store = store;

#define SMAX 1LU<<30
  uchar * smem = aligned_alloc( FD_SPAD_ALIGN, SMAX );
  ctx->spad = fd_spad_join( fd_spad_new( smem, SMAX ) );
  fd_spad_push( ctx->spad );

  ctx->filter = geys_filter_create(ctx->spad, ctx->funk);

  ctx->replay_notify = replay_sham_link_new( aligned_alloc( replay_sham_link_align(), replay_sham_link_footprint() ), args->notify_wksp );

  geys_txn_cache_init( &ctx->txn_cache );
  ctx->replay_exec = replay_exec_sham_link_new( aligned_alloc( replay_exec_sham_link_align(), replay_exec_sham_link_footprint() ), args->replay_exec_wksp );
  ctx->exec_replay = exec_replay_sham_link_new( aligned_alloc( exec_replay_sham_link_align(), exec_replay_sham_link_footprint() ), args->exec_replay_wksp );
  geys_filter_enable_fast_txn( ctx->filter, 1 );

  return ctx;
}

geys_filter_t *
geys_get_filter( geys_fd_ctx_t * ctx ) {
  return ctx->filter;
}

void
geys_fd_loop( geys_fd_ctx_t * ctx ) {
  replay_sham_link_start( ctx->replay_notify );
  replay_exec_sham_link_start( ctx->replay_exec );
  exec_replay_sham_link_start( ctx->exec_replay );
  while( 1 ) {
    replay_exec_sham_link_poll( ctx->replay_exec, ctx );
    exec_replay_sham_link_poll( ctx->exec_replay, ctx );
    replay_sham_link_poll( ctx->replay_notify, ctx );
  }
}

void
replay_sham_link_during_frag( geys_fd_ctx_t * ctx, ulong sig, ulong ctl, void const * msg, ulong sz ) {
  if( FD_UNLIKELY( sig!=REPLAY_SIG_SLOT_COMPLETED ) ) return;

  (void)ctl;
  FD_TEST( sz == sizeof(fd_replay_slot_completed_t) );
  memcpy(&(ctx->last_slot_completed), msg, sz);
}

void
replay_sham_link_after_frag( geys_fd_ctx_t * ctx, ulong sig ) {
  if( FD_UNLIKELY( sig!=REPLAY_SIG_SLOT_COMPLETED ) ) return;

  fd_replay_slot_completed_t * msg = &(ctx->last_slot_completed);
  geys_filter_notify( ctx->filter, msg, 1, NULL, 0UL );
}

void
replay_exec_sham_link_during_frag( geys_fd_ctx_t * ctx, ulong sig, ulong ctl, void const * msg, ulong sz ) {
  (void)ctl;
  if( (sig>>32)!=FD_EXEC_TT_TXN_EXEC ) return;
  if( sz!=sizeof(fd_exec_txn_exec_msg_t) ) return;
  fd_exec_txn_exec_msg_t const * exec_msg = (fd_exec_txn_exec_msg_t const *)msg;
  ulong key = geys_txn_cache_key( exec_msg->bank_idx, exec_msg->txn_idx );
  geys_txn_cache_put( &ctx->txn_cache, key, &exec_msg->txn );
}

void
replay_exec_sham_link_after_frag( geys_fd_ctx_t * ctx, ulong sig ) {
  (void)ctx;
  (void)sig;
}

void
exec_replay_sham_link_during_frag( geys_fd_ctx_t * ctx, ulong sig, ulong ctl, void const * msg, ulong sz ) {
  (void)ctl;
  if( (sig>>32)!=FD_EXEC_TT_TXN_EXEC ) return;
  if( sz!=sizeof(fd_exec_task_done_msg_t) ) return;
  fd_exec_task_done_msg_t const * done = (fd_exec_task_done_msg_t const *)msg;
  ulong key = geys_txn_cache_key( done->bank_idx, done->txn_exec->txn_idx );
  fd_txn_p_t * txn_p = geys_txn_cache_take( &ctx->txn_cache, key );
  if( FD_UNLIKELY( !txn_p ) ) return;
  geys_filter_notify_txn_exec( ctx->filter, done->txn_exec->slot, done->bank_idx, txn_p );
}

void
exec_replay_sham_link_after_frag( geys_fd_ctx_t * ctx, ulong sig ) {
  (void)ctx;
  (void)sig;
}
