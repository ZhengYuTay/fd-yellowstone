#include "local-pragmas.h"

#include <mutex>
#include <unordered_set>
#include <vector>

#include "geyser.grpc.pb.h"
#include "geys_methods.hxx"

#include "fd_replay_msg.h"

extern "C" {
#include "geys_filter.h"
#include "../../util/fd_util.h"
#include "../../util/log/fd_log.h"
#include "../../funk/fd_funk.h"
#include "../../ballet/txn/fd_txn.h"
#include "../../ballet/block/fd_microblock.h"
#include "../../ballet/base58/fd_base58.h"
#include "../../disco/fd_txn_p.h"
#include "../../flamenco/runtime/sysvar/fd_sysvar_base.h"

struct fd_slot_hash;
typedef struct fd_slot_hash fd_slot_hash_t;

struct fd_slot_hashes_global;
typedef struct fd_slot_hashes_global fd_slot_hashes_global_t;

int fd_runtime_load_txn_address_lookup_tables( fd_txn_t const *          txn,
                                               uchar const *             payload,
                                               fd_funk_t *               funk,
                                               fd_funk_txn_xid_t const * xid,
                                               ulong                     slot,
                                               fd_slot_hash_t const *    hashes,
                                               fd_acct_addr_t *          out_accts_alt );

fd_slot_hashes_global_t * fd_sysvar_slot_hashes_read( fd_funk_t *               funk,
                                                      fd_funk_txn_xid_t const * xid,
                                                      uchar *                   slot_hashes_mem );

fd_slot_hashes_global_t * fd_sysvar_slot_hashes_join( void *            shmem,
                                                      fd_slot_hash_t ** slot_hash );

void * fd_sysvar_slot_hashes_leave( fd_slot_hashes_global_t * slot_hashes_global,
                                    fd_slot_hash_t *          slot_hash );
}

struct fd_hash_hasher {
  size_t operator()( fd_hash_t const & key ) const noexcept {
    ulong mix = key.ul[0] ^ key.ul[1] ^ key.ul[2] ^ key.ul[3];
    return (size_t)fd_ulong_hash( mix );
  }
};

struct fd_hash_equal {
  bool operator()( fd_hash_t const & a, fd_hash_t const & b ) const noexcept {
    return ( a.ul[0]==b.ul[0] ) & ( a.ul[1]==b.ul[1] ) &
           ( a.ul[2]==b.ul[2] ) & ( a.ul[3]==b.ul[3] );
  }
};

static inline int
geys_txn_alt_bounds_ok( fd_txn_t const * txn ) {
  if( FD_UNLIKELY( txn->acct_addr_cnt > FD_TXN_ACCT_ADDR_MAX ) ) return 0;
  if( FD_UNLIKELY( txn->addr_table_adtl_cnt > FD_TXN_ACCT_ADDR_MAX ) ) return 0;
  if( FD_UNLIKELY( txn->addr_table_adtl_writable_cnt > txn->addr_table_adtl_cnt ) ) return 0;
  if( FD_UNLIKELY( txn->acct_addr_cnt + txn->addr_table_adtl_cnt > FD_TXN_ACCT_ADDR_MAX ) ) return 0;
  return 1;
}

struct CompiledFilterAccount {
    std::string name_;
    std::unordered_set<fd_hash_t, fd_hash_hasher, fd_hash_equal> keys_;
    std::unordered_set<fd_hash_t, fd_hash_hasher, fd_hash_equal> owners_;
};

struct CompiledFilterSlot {
    std::string name_;
};

struct CompiledFilterTxn {
    std::string name_;
    std::vector<fd_hash_t> acct_include_;
    std::vector<fd_hash_t> acct_exclude_;
    std::vector<fd_hash_t> acct_required_;
};

struct CompiledFilterBlock {
    std::string name_;
    std::vector<fd_hash_t> acct_include_;
    bool include_transactions_;
    bool include_accounts_;
    ::geyser::SubscribeUpdateBlock * currentBlock_ = NULL;
};

class CompiledFilter {
  public:
    static CompiledFilter * compile(::geyser::SubscribeRequest * request) {
      CompiledFilter * filt = new CompiledFilter();
      if( filt->compile_internal(request) )
        return filt;
      delete filt;
      return NULL;
    }

    bool filterAccount(fd_pubkey_t * key, fd_account_meta_t * meta, const uchar * val, ulong val_sz);
    bool filterSlot(fd_replay_slot_completed_t * msg);
    bool filterTxn(fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, ulong acct_cnt, fd_ed25519_sig_t const * sigs);

    bool compile_internal(::geyser::SubscribeRequest * request);

    std::vector<std::unique_ptr<CompiledFilterAccount>> accts_;
    std::vector<std::unique_ptr<CompiledFilterSlot>> slots_;
    std::vector<std::unique_ptr<CompiledFilterTxn>> txns_;
    std::vector<std::unique_ptr<CompiledFilterBlock>> blks_;
};

bool
CompiledFilter::compile_internal(::geyser::SubscribeRequest * request) {
  bool hasfilter = false;

  for( auto& i : request->accounts() ) {
    auto* a = new CompiledFilterAccount();
    a->name_ = i.first;
    auto& f = i.second;
    a->keys_.reserve( (size_t)f.account_size() );
    a->owners_.reserve( (size_t)f.owner_size() );
    for( int j = 0; j < f.account_size(); ++j ) {
      auto& s = f.account(j);
      fd_hash_t hash;
      if( !fd_base58_decode_32( s.c_str(), hash.uc ) ) return false;
      a->keys_.insert(hash);
    }
    for( int j = 0; j < f.owner_size(); ++j ) {
      auto& s = f.owner(j);
      fd_hash_t hash;
      if( !fd_base58_decode_32( s.c_str(), hash.uc ) ) return false;
      a->owners_.insert(hash);
    }
    accts_.emplace_back(a);
    hasfilter = true;
  }

  for( auto& i : request->slots() ) {
    auto* a = new CompiledFilterSlot();
    a->name_ = i.first;
    slots_.emplace_back(a);
    hasfilter = true;
  }

  for( auto& i : request->transactions() ) {
    auto* a = new CompiledFilterTxn();
    a->name_ = i.first;
    auto& f = i.second;
    a->acct_include_.reserve( (size_t)f.account_include_size() );
    a->acct_exclude_.reserve( (size_t)f.account_exclude_size() );
    a->acct_required_.reserve( (size_t)f.account_required_size() );
    for( int j = 0; j < f.account_include_size(); ++j ) {
      auto& s = f.account_include(j);
      fd_hash_t hash;
      if( !fd_base58_decode_32( s.c_str(), hash.uc ) ) return false;
      a->acct_include_.push_back(hash);
    }
    for( int j = 0; j < f.account_exclude_size(); ++j ) {
      auto& s = f.account_exclude(j);
      fd_hash_t hash;
      if( !fd_base58_decode_32( s.c_str(), hash.uc ) ) return false;
      a->acct_exclude_.push_back(hash);
    }
    for( int j = 0; j < f.account_required_size(); ++j ) {
      auto& s = f.account_required(j);
      fd_hash_t hash;
      if( !fd_base58_decode_32( s.c_str(), hash.uc ) ) return false;
      a->acct_required_.push_back(hash);
    }
    txns_.emplace_back(a);
    hasfilter = true;
  }

  for( auto& i : request->blocks() ) {
    auto* a = new CompiledFilterBlock();
    a->name_ = i.first;
    auto& f = i.second;
    a->acct_include_.reserve( (size_t)f.account_include_size() );
    for( int j = 0; j < f.account_include_size(); ++j ) {
      auto& s = f.account_include(j);
      fd_hash_t hash;
      if( !fd_base58_decode_32( s.c_str(), hash.uc ) ) return false;
      a->acct_include_.push_back(hash);
    }
    a->include_transactions_ = f.include_transactions();
    a->include_accounts_ = f.include_accounts();
    blks_.emplace_back(a);
    hasfilter = true;
  }

  return hasfilter;
}

bool
CompiledFilter::filterAccount(fd_pubkey_t * key, fd_account_meta_t * meta, const uchar * val, ulong val_sz) {
  (void)val;
  (void)val_sz;
  fd_hash_t owner;
  int owner_init = 0;
  for( auto& f : accts_ ) {
    if( !f->keys_.empty() && f->keys_.find( *key ) != f->keys_.end() ) return true;
    if( !f->owners_.empty() ) {
      if( !owner_init ) {
        fd_memcpy( owner.uc, meta->owner, 32UL );
        owner_init = 1;
      }
      if( f->owners_.find( owner ) != f->owners_.end() ) return true;
    }
  }
  return false;
}

bool
CompiledFilter::filterSlot(fd_replay_slot_completed_t * msg) {
  if( !slots_.empty() ) {
    return true;
  }
  return false;
}

bool
CompiledFilter::filterTxn(fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, ulong acct_cnt, fd_ed25519_sig_t const * sigs) {
  (void)msg;
  (void)txn;
  (void)sigs;
  for( auto& f : txns_ ) {
    if( !f->acct_include_.empty() ) {
      for( auto& h : f->acct_include_ ) {
        for( uint j = 0; j < acct_cnt; ++j ) {
          if( !memcmp( h.uc, accs[j].uc, 32 ) ) goto success;
        }
      }
      return false;
      success: ;
    }
    if( !f->acct_exclude_.empty() ) {
      for( auto& h : f->acct_exclude_ ) {
        for( uint j = 0; j < acct_cnt; ++j ) {
          if( !memcmp( h.uc, accs[j].uc, 32 ) ) return false;
        }
      }
    }
    if( !f->acct_required_.empty() ) {
      for( auto& h : f->acct_required_ ) {
        for( uint j = 0; j < acct_cnt; ++j ) {
          if( !memcmp( h.uc, accs[j].uc, 32 ) ) goto success2;
        }
        return false;
        success2: ;
      }
    }
    return true;
  }
  return false;
}

struct geys_filter {
    struct Elem {
        CompiledFilter * filter_;
        GeyserSubscribeReactor * reactor_;
    };
    std::vector<Elem> elems_;
    std::mutex elems_lock_;
    fd_spad_t * spad_;
    fd_funk_t * funk_;
    GeyserServiceImpl * serv_;
    bool load_accts_ = false;
    bool acct_updates_ = false;
    bool txn_acct_filters_ = false;
    bool acct_owner_filters_ = false;
    bool block_includes_accounts_ = false;
    bool fast_txn_ = false;
    std::unordered_set<fd_hash_t, fd_hash_hasher, fd_hash_equal> acct_keys_;
    fd_funk_txn_xid_t slot_hashes_xid_;
    fd_slot_hash_t * slot_hashes_ = NULL;
    fd_slot_hashes_global_t * slot_hashes_global_ = NULL;
    bool slot_hashes_valid_ = false;
    alignas(FD_SYSVAR_SLOT_HASHES_ALIGN) uchar slot_hashes_mem_[FD_SYSVAR_SLOT_HASHES_FOOTPRINT];

    geys_filter(fd_spad_t * spad, fd_funk_t * funk) : spad_(spad), funk_(funk) {
      fd_memset( &slot_hashes_xid_, 0, sizeof(slot_hashes_xid_) );
    }
    void rebuild_state( void );
    void notify_acct(ulong slot, fd_pubkey_t * key, fd_ed25519_sig_t const * sig, fd_account_meta_t * meta, const uchar * val, ulong val_sz);
    void notify_acct_fast(ulong slot, fd_pubkey_t * key, fd_ed25519_sig_t const * sig, fd_account_meta_t * meta, const uchar * val, ulong val_sz);
    void notify_slot(fd_replay_slot_completed_t * msg);
    void notify_txn(fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs);
    void notify_txn_block(fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs);
    void notify_txn_exec(ulong slot, ulong bank_idx, fd_txn_p_t const * txn_p);

    fd_slot_hash_t const * slot_hashes_for_xid( fd_funk_txn_xid_t const * xid ) {
      if( FD_UNLIKELY( slot_hashes_valid_ && !fd_funk_txn_xid_eq( &slot_hashes_xid_, xid ) ) ) {
        fd_sysvar_slot_hashes_leave( slot_hashes_global_, slot_hashes_ );
        slot_hashes_valid_ = false;
        slot_hashes_ = NULL;
        slot_hashes_global_ = NULL;
      }
      if( FD_UNLIKELY( !slot_hashes_valid_ ) ) {
        fd_slot_hashes_global_t * slot_hashes_global = fd_sysvar_slot_hashes_read( funk_, xid, slot_hashes_mem_ );
        if( FD_UNLIKELY( !slot_hashes_global ) ) {
          slot_hashes_valid_ = false;
          slot_hashes_ = NULL;
          slot_hashes_global_ = NULL;
          return NULL;
        }
        fd_sysvar_slot_hashes_join( slot_hashes_global, &slot_hashes_ );
        slot_hashes_global_ = slot_hashes_global;
        slot_hashes_xid_ = *xid;
        slot_hashes_valid_ = true;
      }
      return slot_hashes_;
    }
};

static inline fd_funk_rec_key_t
geys_funk_acc_key( fd_pubkey_t const * pubkey ) {
  fd_funk_rec_key_t key = {0};
  fd_memcpy( key.uc, pubkey, sizeof(fd_pubkey_t) );
  return key;
}

static fd_funk_txn_t *
geys_funk_txn_query( fd_funk_txn_map_t * txn_map,
                     fd_funk_txn_xid_t const * xid ) {
  fd_funk_txn_map_query_t query[1];
  for(;;) {
    int err = fd_funk_txn_map_query_try( txn_map, xid, NULL, query, FD_MAP_FLAG_BLOCKING );
    if( FD_UNLIKELY( err==FD_MAP_ERR_AGAIN ) ) continue;
    if( FD_UNLIKELY( err!=FD_MAP_SUCCESS ) ) return NULL;
    fd_funk_txn_t * txn = fd_funk_txn_map_query_ele( query );
    if( FD_LIKELY( fd_funk_txn_map_query_test( query )==FD_MAP_SUCCESS ) ) return txn;
  }
}

static uchar *
geys_filter_copy_account( fd_spad_t *             spad,
                          fd_funk_t *             funk,
                          fd_funk_txn_t *         funk_txn,
                          fd_funk_rec_key_t const *recid,
                          ulong *                 val_sz ) {
  fd_funk_rec_query_t   query[1];
  fd_funk_rec_t const * rec = fd_funk_rec_query_try( funk, funk_txn ? &funk_txn->xid : NULL, recid, query );
  if( FD_UNLIKELY( !rec ) ) return NULL;

  ulong raw_sz = fd_funk_val_sz( rec );
  if( FD_UNLIKELY( !raw_sz ) ) return NULL;

  void const * raw = fd_funk_val_const( rec, fd_funk_wksp( funk ) );
  if( FD_UNLIKELY( !raw ) ) return NULL;

  uchar * buf = (uchar *)fd_spad_alloc( spad, alignof(fd_account_meta_t), raw_sz );
  if( FD_UNLIKELY( !buf ) ) {
    FD_LOG_WARNING(( "geyser filter could not allocate %lu bytes for account copy", raw_sz ));
    return NULL;
  }
  fd_memcpy( buf, raw, raw_sz );
  if( val_sz ) *val_sz = raw_sz;
  return buf;
}

geys_filter_t *
geys_filter_create(fd_spad_t * spad, fd_funk_t * funk) {
  return new geys_filter(spad, funk);
}

void
geys_filter_set_service(geys_filter_t * filter, /* GeyserServiceImpl */ void * serv) {
  filter->serv_ = (GeyserServiceImpl *)serv;
}

void
geys_filter::rebuild_state( void ) {
  load_accts_ = false;
  acct_updates_ = false;
  txn_acct_filters_ = false;
  acct_owner_filters_ = false;
  block_includes_accounts_ = false;
  acct_keys_.clear();
  {
    ulong key_cnt = 0UL;
    for( auto const & i : elems_ ) {
      for( auto const & acct : i.filter_->accts_ ) {
        key_cnt += acct->keys_.size();
      }
    }
    acct_keys_.reserve( key_cnt );
  }

  for( auto const & i : elems_ ) {
    if( !i.filter_->accts_.empty() ) {
      load_accts_ = true;
      acct_updates_ = true;
      for( auto const & acct : i.filter_->accts_ ) {
        if( !acct->owners_.empty() ) acct_owner_filters_ = true;
        for( auto const & key : acct->keys_ ) acct_keys_.insert( key );
      }
    }
    for( auto const & t : i.filter_->txns_ ) {
      if( !t->acct_include_.empty() || !t->acct_exclude_.empty() || !t->acct_required_.empty() ) {
        txn_acct_filters_ = true;
        break;
      }
    }
    for( auto const & blk : i.filter_->blks_ ) {
      if( blk->include_accounts_ ) {
        load_accts_ = true;
        block_includes_accounts_ = true;
        break;
      }
    }
  }
}

void
geys_filter_add_sub(geys_filter_t * filter, /* SubscribeRequest*/ void * request_void, GeyserSubscribeReactor_t * reactor) {
  auto* request = (::geyser::SubscribeRequest *) request_void;
  auto* f = CompiledFilter::compile(request);
  if( !f) return;
  std::lock_guard<std::mutex> lk( filter->elems_lock_ );
  filter->elems_.push_back( { f, reactor } );
  filter->rebuild_state();
}

void
geys_filter_un_sub(geys_filter_t * filter, GeyserSubscribeReactor_t * reactor) {
  std::lock_guard<std::mutex> lk( filter->elems_lock_ );
  for( auto i = filter->elems_.begin(); i != filter->elems_.end(); ) {
    if( i->reactor_ == reactor ) {
      delete i->filter_;
      i = filter->elems_.erase(i);
    } else
      ++i;
  }
  filter->rebuild_state();
}

void
geys_filter::notify_acct(ulong slot, fd_pubkey_t * key, fd_ed25519_sig_t const * sig, fd_account_meta_t * meta, const uchar * val, ulong val_sz) {
  for( auto& i : elems_ ) {
    if( !fast_txn_ && !i.filter_->accts_.empty() && i.filter_->filterAccount(key, meta, val, val_sz) ) {
      GeyserServiceImpl::updateAcct(i.reactor_, slot, key, sig, meta, val, val_sz);
    }
    for( auto& j : i.filter_->blks_ ) {
      if( j->include_accounts_ ) {
        if( !j->currentBlock_ ) j->currentBlock_ = new ::geyser::SubscribeUpdateBlock();
        GeyserServiceImpl::addAcct(j->currentBlock_, slot, key, sig, meta, val, val_sz);
      }
    }
  }
}

void
geys_filter::notify_acct_fast(ulong slot, fd_pubkey_t * key, fd_ed25519_sig_t const * sig, fd_account_meta_t * meta, const uchar * val, ulong val_sz) {
  for( auto& i : elems_ ) {
    if( i.filter_->accts_.empty() ) continue;
    if( i.filter_->filterAccount(key, meta, val, val_sz) ) {
      GeyserServiceImpl::updateAcct(i.reactor_, slot, key, sig, meta, val, val_sz);
    }
  }
}

void
geys_filter::notify_slot(fd_replay_slot_completed_t * msg) {
  for( auto& i : elems_ ) {
    if( i.filter_->filterSlot(msg) ) {
      GeyserServiceImpl::updateSlot(i.reactor_, msg);
    }
  }
}

void
geys_filter::notify_txn(fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs) {
  uchar const * payload = ((uchar const *)sigs) - txn->signature_off;
  fd_pubkey_t * accs_filter = accs;
  ulong acct_cnt = txn->acct_addr_cnt;
  fd_acct_addr_t alt_accts[FD_TXN_ACCT_ADDR_MAX];
  fd_pubkey_t accs_all[FD_TXN_ACCT_ADDR_MAX];

  if( txn->addr_table_adtl_cnt && (load_accts_ || txn_acct_filters_) && FD_LIKELY( geys_txn_alt_bounds_ok( txn ) ) ) {
    fd_funk_txn_xid_t xid = { .ul = { msg->slot, msg->bank_idx } };
    fd_slot_hash_t const * hashes = slot_hashes_for_xid( &xid );
    if( hashes ) {
      int err = fd_runtime_load_txn_address_lookup_tables( txn, payload, funk_, &xid, msg->slot, hashes, alt_accts );
      if( FD_LIKELY( !err ) ) {
        fd_memcpy( accs_all, accs, txn->acct_addr_cnt * sizeof(fd_pubkey_t) );
        fd_memcpy( accs_all + txn->acct_addr_cnt, alt_accts, txn->addr_table_adtl_cnt * sizeof(fd_pubkey_t) );
        accs_filter = accs_all;
        acct_cnt = txn->acct_addr_cnt + txn->addr_table_adtl_cnt;
      }
    }
  }

  for( auto& i : elems_ ) {
    if( i.filter_->filterTxn(msg, txn, accs_filter, acct_cnt, sigs) ) {
      GeyserServiceImpl::updateTxn(i.reactor_, msg, txn, accs, sigs, payload);
    }
    for( auto& j : i.filter_->blks_ ) {
      if( j->include_transactions_ ) {
        if( !j->currentBlock_ ) j->currentBlock_ = new ::geyser::SubscribeUpdateBlock();
        GeyserServiceImpl::addTxn(j->currentBlock_, msg, txn, accs, sigs, payload);
      }
    }
  }
}

void
geys_filter::notify_txn_block(fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs) {
  uchar const * payload = ((uchar const *)sigs) - txn->signature_off;
  for( auto& i : elems_ ) {
    for( auto& j : i.filter_->blks_ ) {
      if( j->include_transactions_ ) {
        if( !j->currentBlock_ ) j->currentBlock_ = new ::geyser::SubscribeUpdateBlock();
        GeyserServiceImpl::addTxn(j->currentBlock_, msg, txn, accs, sigs, payload);
      }
    }
  }
}

void
geys_filter::notify_txn_exec(ulong slot, ulong bank_idx, fd_txn_p_t const * txn_p) {
  fd_txn_t * txn = TXN( txn_p );
  uchar const * payload = txn_p->payload;
  fd_pubkey_t * accs = (fd_pubkey_t *)(payload + txn->acct_addr_off);
  fd_ed25519_sig_t const * sigs = (fd_ed25519_sig_t const *)(payload + txn->signature_off);
  fd_pubkey_t * accs_filter = accs;
  ulong acct_cnt = txn->acct_addr_cnt;
  int alt_ok = 0;
  fd_acct_addr_t alt_accts[FD_TXN_ACCT_ADDR_MAX];
  fd_pubkey_t accs_all[FD_TXN_ACCT_ADDR_MAX];

  if( txn->addr_table_adtl_cnt && (acct_updates_ || txn_acct_filters_) && FD_LIKELY( geys_txn_alt_bounds_ok( txn ) ) ) {
    fd_funk_txn_xid_t xid = { .ul = { slot, bank_idx } };
    fd_slot_hash_t const * hashes = slot_hashes_for_xid( &xid );
    if( hashes ) {
      int err = fd_runtime_load_txn_address_lookup_tables( txn, payload, funk_, &xid, slot, hashes, alt_accts );
      if( FD_LIKELY( !err ) ) {
        alt_ok = 1;
        fd_memcpy( accs_all, accs, txn->acct_addr_cnt * sizeof(fd_pubkey_t) );
        fd_memcpy( accs_all + txn->acct_addr_cnt, alt_accts, txn->addr_table_adtl_cnt * sizeof(fd_pubkey_t) );
        accs_filter = accs_all;
        acct_cnt = txn->acct_addr_cnt + txn->addr_table_adtl_cnt;
      }
    }
  }

  for( auto& i : elems_ ) {
    if( i.filter_->filterTxn(NULL, txn, accs_filter, acct_cnt, sigs) ) {
      GeyserServiceImpl::updateTxnExec(i.reactor_, slot, txn, accs, sigs, payload);
    }
  }

  if( acct_updates_ ) {
    int filter_by_key = (!acct_owner_filters_) && (!acct_keys_.empty());
    fd_funk_txn_map_t * txn_map = fd_funk_txn_map( funk_ );
    fd_funk_txn_xid_t xid;
    xid.ul[0] = slot;
    xid.ul[1] = bank_idx;
    fd_funk_txn_t * funk_txn = geys_funk_txn_query( txn_map, &xid );
    if( FD_UNLIKELY( !funk_txn ) ) return;

    for( int i = 0; i < txn->acct_addr_cnt; i++ ) {
      bool writable = ((i < (int)txn->signature_cnt - txn->readonly_signed_cnt) ||
                       ((i >= (int)txn->signature_cnt) && (i < (int)txn->acct_addr_cnt - txn->readonly_unsigned_cnt)));
      if( !writable ) continue;
      if( filter_by_key && acct_keys_.find( accs[i] ) == acct_keys_.end() ) continue;

      fd_spad_push(spad_);

      fd_funk_rec_key_t recid = geys_funk_acc_key(&accs[i]);
      ulong val_sz = 0UL;
      uchar * val = geys_filter_copy_account( spad_, funk_, funk_txn, &recid, &val_sz );
      if( val && val_sz>=sizeof(fd_account_meta_t) ) {
        notify_acct_fast(slot, &accs[i], sigs, (fd_account_meta_t *)val, val + sizeof(fd_account_meta_t), val_sz - sizeof(fd_account_meta_t));
      }

      fd_spad_pop(spad_);
    }

    if( alt_ok ) {
      fd_pubkey_t const * alt_pubkeys = (fd_pubkey_t const *)alt_accts;
      for( int i = 0; i < (int)txn->addr_table_adtl_cnt; i++ ) {
        bool writable = (i < (int)txn->addr_table_adtl_writable_cnt);
        if( !writable ) continue;
        if( filter_by_key && acct_keys_.find( alt_pubkeys[i] ) == acct_keys_.end() ) continue;

        fd_spad_push(spad_);

        fd_funk_rec_key_t recid = geys_funk_acc_key(&alt_pubkeys[i]);
        ulong val_sz = 0UL;
        uchar * val = geys_filter_copy_account( spad_, funk_, funk_txn, &recid, &val_sz );
        if( val && val_sz>=sizeof(fd_account_meta_t) ) {
          notify_acct_fast(slot, (fd_pubkey_t *)&alt_pubkeys[i], sigs, (fd_account_meta_t *)val, val + sizeof(fd_account_meta_t), val_sz - sizeof(fd_account_meta_t));
        }

        fd_spad_pop(spad_);
      }
    }
  }
}

void
geys_filter_notify(geys_filter_t * filter, fd_replay_slot_completed_t * msg, int slot_complete, uchar * blk_data, ulong blk_sz) {
  if( FD_UNLIKELY( !filter->serv_ ) ) return;
  filter->serv_->notify(msg);

  std::lock_guard<std::mutex> lk( filter->elems_lock_ );
  if( FD_UNLIKELY( filter->elems_.empty() ) ) return;

  if( FD_UNLIKELY( !blk_data || !blk_sz ) ) {
    if( slot_complete ) filter->notify_slot(msg);
    return;
  }

  int need_parse = filter->load_accts_ && !(filter->fast_txn_ && filter->acct_updates_);
  if( !need_parse ) {
    for( auto const & i : filter->elems_ ) {
      if( !filter->fast_txn_ && !i.filter_->txns_.empty() ) { need_parse = 1; break; }
      for( auto const & blk : i.filter_->blks_ ) {
        if( blk->include_transactions_ || blk->include_accounts_ ) { need_parse = 1; break; }
      }
      if( need_parse ) break;
    }
  }
  if( FD_UNLIKELY( !need_parse ) ) {
    if( slot_complete ) filter->notify_slot(msg);
    return;
  }

  fd_funk_txn_map_t * txn_map = fd_funk_txn_map( filter->funk_ );
  fd_funk_txn_xid_t xid;
  xid.ul[0] = msg->slot;
  xid.ul[1] = msg->bank_idx;
  fd_funk_txn_t * funk_txn = geys_funk_txn_query( txn_map, &xid );
  fd_slot_hash_t const * hashes = NULL;
  if( filter->load_accts_ || filter->txn_acct_filters_ ) {
    hashes = filter->slot_hashes_for_xid( &xid );
  }

  int filter_by_key = filter->acct_updates_ &&
                      (!filter->acct_owner_filters_) &&
                      (!filter->acct_keys_.empty()) &&
                      (!filter->block_includes_accounts_);

  ulong blockoff = 0;
  while (blockoff < blk_sz) {
    if ( blockoff + sizeof(ulong) > blk_sz )
      return;
    ulong mcount = *(const ulong *)(blk_data + blockoff);
    blockoff += sizeof(ulong);

    /* Loop across microblocks */
    for (ulong mblk = 0; mblk < mcount; ++mblk) {
      if ( blockoff + sizeof(fd_microblock_hdr_t) > blk_sz )
        FD_LOG_ERR(("premature end of block"));
      fd_microblock_hdr_t * hdr = (fd_microblock_hdr_t *)((const uchar *)blk_data + blockoff);
      blockoff += sizeof(fd_microblock_hdr_t);

      /* Loop across transactions */
      for ( ulong txn_idx = 0; txn_idx < hdr->txn_cnt; txn_idx++ ) {
        uchar txn_out[FD_TXN_MAX_SZ];
        ulong pay_sz = 0;
        const uchar* raw = (const uchar *)blk_data + blockoff;
        ulong txn_sz = fd_txn_parse_core( raw, fd_ulong_min( blk_sz - blockoff, FD_TXN_MTU ), txn_out, NULL, &pay_sz, FD_TXN_INSTR_MAX );
        if ( txn_sz == 0 || txn_sz > FD_TXN_MAX_SZ ) {
          FD_LOG_ERR( ( "failed to parse transaction %lu in microblock %lu", txn_idx, mblk ) );
        }
        fd_txn_t * txn = (fd_txn_t *)txn_out;

        fd_pubkey_t * accs = (fd_pubkey_t *)((uchar *)raw + txn->acct_addr_off);
        fd_ed25519_sig_t const * sigs = (fd_ed25519_sig_t const *)(raw + txn->signature_off);
        if( filter->fast_txn_ ) {
          filter->notify_txn_block( msg, txn, accs, sigs );
        } else {
          filter->notify_txn( msg, txn, accs, sigs );
        }

        /* Loop across accoounts */
        if( filter->load_accts_ ) {
          int alt_ok = 0;
          fd_acct_addr_t alt_accts[FD_TXN_ACCT_ADDR_MAX];
          if( txn->addr_table_adtl_cnt && hashes && FD_LIKELY( geys_txn_alt_bounds_ok( txn ) ) ) {
            int err = fd_runtime_load_txn_address_lookup_tables( txn, raw, filter->funk_, &xid, msg->slot, hashes, alt_accts );
            if( FD_LIKELY( !err ) ) alt_ok = 1;
          }

          for( int i = 0; i < txn->acct_addr_cnt; i++ ) {
            bool writable = ((i < txn->signature_cnt - txn->readonly_signed_cnt) ||
                             ((i >= txn->signature_cnt) && (i < txn->acct_addr_cnt - txn->readonly_unsigned_cnt)));
            if( !writable ) continue;
            if( filter_by_key && filter->acct_keys_.find( accs[i] ) == filter->acct_keys_.end() ) continue;

            fd_spad_push(filter->spad_);

            fd_funk_rec_key_t recid = geys_funk_acc_key(&accs[i]);
            ulong val_sz = 0UL;
            uchar * val = geys_filter_copy_account( filter->spad_, filter->funk_, funk_txn, &recid, &val_sz );
            if( val && val_sz>=sizeof(fd_account_meta_t) ) {
              filter->notify_acct(msg->slot, &accs[i], sigs, (fd_account_meta_t *)val, val + sizeof(fd_account_meta_t), val_sz - sizeof(fd_account_meta_t));
            }

            fd_spad_pop(filter->spad_);
          }

          if( alt_ok ) {
            fd_pubkey_t const * alt_pubkeys = (fd_pubkey_t const *)alt_accts;
            for( int i = 0; i < (int)txn->addr_table_adtl_cnt; i++ ) {
              bool writable = (i < (int)txn->addr_table_adtl_writable_cnt);
              if( !writable ) continue;
              if( filter_by_key && filter->acct_keys_.find( alt_pubkeys[i] ) == filter->acct_keys_.end() ) continue;

              fd_spad_push(filter->spad_);

              fd_funk_rec_key_t recid = geys_funk_acc_key(&alt_pubkeys[i]);
              ulong val_sz = 0UL;
              uchar * val = geys_filter_copy_account( filter->spad_, filter->funk_, funk_txn, &recid, &val_sz );
              if( val && val_sz>=sizeof(fd_account_meta_t) ) {
                filter->notify_acct(msg->slot, (fd_pubkey_t *)&alt_pubkeys[i], sigs, (fd_account_meta_t *)val, val + sizeof(fd_account_meta_t), val_sz - sizeof(fd_account_meta_t));
              }

              fd_spad_pop(filter->spad_);
            }
          }
        }

        blockoff += pay_sz;
      }
    }
  }
  if ( blockoff != blk_sz )
    FD_LOG_ERR(("garbage at end of block"));

  for( auto& i : filter->elems_ ) {
    for( auto& j : i.filter_->blks_ ) {
      GeyserServiceImpl::sendUpdateBlock( i.reactor_, j->currentBlock_, msg );
      j->currentBlock_ = NULL;
    }
  }
  if( slot_complete ) {
    filter->notify_slot(msg);
  }
}

void
geys_filter_notify_txn_exec(geys_filter_t * filter, ulong slot, ulong bank_idx, fd_txn_p_t const * txn_p) {
  if( FD_UNLIKELY( !filter->serv_ ) ) return;
  std::lock_guard<std::mutex> lk( filter->elems_lock_ );
  if( FD_UNLIKELY( filter->elems_.empty() ) ) return;
  filter->notify_txn_exec( slot, bank_idx, txn_p );
}

void
geys_filter_enable_fast_txn(geys_filter_t * filter, int enable) {
  filter->fast_txn_ = !!enable;
}
