#ifndef HEADER_fd_src_app_geys_filter_h
#define HEADER_fd_src_app_geys_filter_h

#include "../../util/fd_util_base.h"
#include "../../disco/fd_txn_p.h"

#ifdef __cplusplus
extern "C" {
#endif

struct fd_spad_private;
typedef struct fd_spad_private fd_spad_t;

struct fd_funk_private;
typedef struct fd_funk_private fd_funk_t;

struct fd_replay_slot_completed;
typedef struct fd_replay_slot_completed fd_replay_slot_completed_t;

typedef struct GeyserSubscribeReactor GeyserSubscribeReactor_t;
typedef struct fd_blockstore fd_blockstore_t;
typedef struct geys_filter geys_filter_t;

geys_filter_t * geys_filter_create(fd_spad_t * spad, fd_funk_t * funk);

void geys_filter_set_service(geys_filter_t * filter, /* GeyserServiceImpl */ void * serv);

void geys_filter_add_sub(geys_filter_t * filter, /* SubscribeRequest*/ void * request, GeyserSubscribeReactor_t * reactor);

void geys_filter_un_sub(geys_filter_t * filter, GeyserSubscribeReactor_t * reactor);

void geys_filter_notify(geys_filter_t * filter, fd_replay_slot_completed_t * msg, int slot_complete, uchar * blk_data, ulong blk_sz);

void geys_filter_notify_txn_exec(geys_filter_t * filter, ulong slot, ulong bank_idx, fd_txn_p_t const * txn_p);

void geys_filter_enable_fast_txn(geys_filter_t * filter, int enable);

#ifdef __cplusplus
}
#endif

#endif /* HEADER_fd_src_app_geys_filter_h */
